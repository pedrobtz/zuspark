# Sessions (design §7.2). A connection is an environment, so that the
# server-side session id learnt from the first response is shared by every
# reference to it. What every copy of it in this R process shares, copies
# that unserialize() made included, is in the `channels` registry: the
# channel, the process that connected, and whether it was released.

#' Connect to a Spark Connect server
#'
#' `spark_connect()` opens a session on a Spark Connect endpoint: it builds
#' the gRPC channel the connection string describes, proves it with one
#' `Config` call and one `SparkVersion` call, and refuses servers older than
#' Spark 3.5.0. `spark_disconnect()` releases the session on the server and
#' closes the channel.
#'
#' A copy of the connection, or of a query or error holding it, that
#' [unserialize()] makes in the same R session shares the connection's
#' state: a release through either is seen by both, and the session stays
#' open while a copy in use remains. A copy made in another R session can't
#' reach the connection. A process forked from the one that connected
#' (`parallel::mcparallel()`, say) may use the connection, but the session
#' is its parent's: the child never releases it, and `spark_disconnect()`
#' there closes only the child's view.
#'
#' @param url A connection string, `sc://host:port/;param=value;...`. It
#'   defaults to the `SPARK_REMOTE` environment variable. The default port
#'   is 15002. The reserved parameters are `token` (a bearer token; it
#'   turns TLS on, except to `localhost` without `use_ssl`), `use_ssl`,
#'   `user_id`, `user_agent`, `session_id`, `grpc_max_message_size`,
#'   `grpc_keepalive_enabled`, `grpc_keepalive_time_ms`,
#'   `grpc_keepalive_timeout_ms` and `grpc_keepalive_without_calls`
#'   (accepted and ignored, as PySpark does). Every other parameter is sent
#'   as a header on every call.
#' @param ... Named parameters added to those of `url`, before any query or
#'   fragment, such as `token = "..."`.
#' @param user_id,session_id,user_agent The user id sent with every call
#'   (by default the `user_id` parameter, then `SPARK_USER`, then `USER`),
#'   the session's id (a UUID; by default a new version 4 UUID), and the
#'   text that starts the client type the server logs (by default
#'   `SPARK_CONNECT_USER_AGENT`, then `"zuspark"`). Each takes precedence
#'   over the parameter of the same name in `url`.
#' @param headers Extra headers for every call, for names that are not
#'   valid in a URL: a named character vector, or a named list of single
#'   strings. A name may be given only once, in any case.
#' @param deadline A positive number of seconds that each call other than
#'   a query may take, counted afresh for each call. The default is 30. A
#'   date-time is refused. The best-effort calls zuspark makes to clean up,
#'   the releases of a result and the interrupt after an R interrupt, take
#'   at most 5 seconds.
#'
#' @return `spark_connect()` returns a `zuspark_connection`.
#'   `spark_disconnect()` returns `TRUE` invisibly, also when the server
#'   had already lost the session (after a restart, say) and in a forked
#'   child, or `FALSE` if `spark_disconnect()` had already released it.
#' @export
#' @examplesIf nzchar(Sys.getenv("SPARK_REMOTE"))
#' con <- spark_connect()
#' con
#' spark_disconnect(con)
spark_connect <- function(
  url = Sys.getenv("SPARK_REMOTE"),
  ...,
  user_id = NULL,
  session_id = NULL,
  user_agent = NULL,
  headers = NULL,
  deadline = NULL
) {
  if (!is_string(url)) {
    url_abort(
      "url",
      "No connection string: pass `url`, or set SPARK_REMOTE, such as 'sc://localhost:15002'."
    )
  }
  check_text_arg(user_id, "user_id")
  check_text_arg(user_agent, "user_agent")
  # Sent in every request, as UTF-8 (#133).
  if (!is.null(user_id)) {
    user_id <- utf8_text(user_id, "`user_id`", "zuspark_url_error", "user_id")
  }
  if (!is.null(user_agent)) {
    user_agent <- utf8_text(
      user_agent,
      "`user_agent`",
      "zuspark_url_error",
      "user_agent"
    )
  }
  check_deadline(deadline)
  url <- utf8_text(url, "The connection string", "zuspark_url_error", "url")
  url <- append_url_params(url, list(...))
  u <- parse_spark_url(url)

  user_id <- user_id %||%
    u$user_id %||%
    utf8_text(
      default_user_id(),
      "The user name",
      "zuspark_url_error",
      "user_id"
    )
  session_id <- session_id %||% u$session_id %||% new_uuid()
  check_session_id(session_id)
  # A classed id, such as zuid's uuid, would never be identical() to the
  # plain string the server answers with.
  session_id <- as.character(unclass(session_id))

  metadata <- connection_metadata(u, headers)
  credentials <- connection_credentials(u, metadata)
  metadata <- metadata[tolower(names(metadata)) != "authorization"]

  con <- new.env(parent = emptyenv())
  con$url <- redact_url(url)
  con$endpoint <- u$url
  con$session_id <- session_id
  con$server_side_session_id <- NULL
  con$user_id <- user_id
  con$client_type <- client_type(user_agent %||% u$user_agent)
  con$deadline <- deadline %||% 30
  con$transport <- getOption("zuspark.transport", grpc_transport)
  # The channel holds the headers, which may carry credentials of their
  # own, so it is kept in the namespace's registry, not on the connection:
  # a query or an error that is saved or sent to another process carries
  # the connection, and with it only the key (#26). The token itself goes
  # to zugrpc as call credentials, which zugrpc keeps out of the channel
  # (#163).
  con$channel_key <- new_uuid()
  class(con) <- "zuspark_connection"
  # Whatever ends the connect early, an error or an R interrupt, the
  # channel is closed and forgotten, and the session released if Config
  # answered, since Config made it (#37, #113).
  connected <- FALSE
  opened <- FALSE
  on.exit(if (!connected) abandon_connection(con, opened))
  channel <- zugrpc::grpc_channel(
    u$url,
    headers = if (length(metadata)) metadata,
    credentials = credentials,
    keepalive = u$keepalive,
    max_message = u$max_message
  )
  hold_connection(con, new_connection_state(con$channel_key, channel))
  config_rpc(con, list(get_all = list()))
  opened <- TRUE
  con$spark_version <- version_rpc(con)
  check_server_version(con)
  connected <- TRUE
  con
}

# A connect that failed or was interrupted. The release has a short
# deadline (cleanup_deadline()), and an error or an interrupt during it ends the release only:
# the condition that ended the connect is the one the caller gets (#113).
# The connection was never returned, so nothing else holds its state.
abandon_connection <- function(con, opened) {
  if (opened) {
    tryCatch(
      release_session(con, deadline = cleanup_deadline(con)),
      error = function(e) NULL,
      interrupt = function(e) NULL
    )
  }
  close_connection(con)
  key <- con$channel_key
  if (exists(key, envir = channels, inherits = FALSE)) {
    rm(list = key, envir = channels)
  }
  invisible()
}

#' @rdname spark_connect
#' @param con A `zuspark_connection`.
#' @param allow_reconnect If `TRUE`, the server lets a later connection
#'   reuse this session's id. By default the id is retired with the
#'   session.
#' @export
spark_disconnect <- function(con, allow_reconnect = FALSE) {
  con <- unwrap_con(con)
  check_connection(con)
  if (
    !is.logical(allow_reconnect) ||
      length(allow_reconnect) != 1L ||
      is.na(allow_reconnect)
  ) {
    zuspark_abort("zuspark_error", "`allow_reconnect` must be TRUE or FALSE.")
  }
  state <- connection_state(con)
  if (!is.null(state) && state$released) {
    return(invisible(FALSE))
  }
  # A copy made in another R session has no channel here, and says so
  # rather than report a release it could not send (#26).
  connection_channel(con)
  on.exit(close_connection(con))
  # A forked child shares the parent's session: it closes only its own
  # view of the connection, and the parent's session stays open (#138).
  if (!identical(state$pid, Sys.getpid())) {
    return(invisible(TRUE))
  }
  tryCatch(
    release_session(con, allow_reconnect = isTRUE(allow_reconnect)),
    # A server that lost the session, a restart for one, has ended it:
    # the release is done either way. Whether it can tell depends on
    # whether a call since made it a fresh session, so the answer must
    # not (#155).
    zuspark_session_error = function(e) NULL
  )
  invisible(TRUE)
}

#' Inspect a session
#'
#' `spark_version()` is the Spark version the server reported when the
#' session was opened. `spark_session_id()` gives the session's two ids:
#' the client's, sent with every call, and the server's, which the server
#' returns on every response and which changes if the server restarts.
#'
#' @inheritParams spark_disconnect
#' @return `spark_version()` returns a string such as `"4.2.1"`.
#'   `spark_session_id()` returns a character vector with names `client`
#'   and `server`.
#' @export
#' @examplesIf nzchar(Sys.getenv("SPARK_REMOTE"))
#' con <- spark_connect()
#' spark_version(con)
#' spark_session_id(con)
#' spark_disconnect(con)
spark_version <- function(con) {
  con <- unwrap_con(con)
  check_connection(con)
  con$spark_version
}

#' @rdname spark_version
#' @export
spark_session_id <- function(con) {
  con <- unwrap_con(con)
  check_connection(con)
  c(
    client = con$session_id,
    server = con$server_side_session_id %||% NA_character_
  )
}

#' @export
print.zuspark_connection <- function(x, ...) {
  state <- connection_state(x)
  status <- if (is.null(state)) {
    "not open in this R session"
  } else if (state$released) {
    "released"
  } else {
    paste("Spark", x$spark_version %||% "?")
  }
  cat(sprintf("<zuspark_connection> %s (%s)\n", x$url, status))
  cat(sprintf("  session: %s\n", x$session_id))
  invisible(x)
}

# The fields every request carries. ReleaseSession has no field for the
# observed server-side id, so `observed = FALSE` leaves it out.
session_fields <- function(con, observed = TRUE) {
  check_open(con)
  fields <- list(
    session_id = con$session_id,
    user_context = list(user_id = con$user_id),
    client_type = con$client_type
  )
  if (observed && !is.null(con$server_side_session_id)) {
    fields$client_observed_server_side_session_id <- con$server_side_session_id
  }
  fields
}

# Every response repeats both ids. The client's must be ours; the server's
# is learnt from the first response, and a different one later means the
# server lost the session (a restart that reused the client id).
observe_session <- function(con, response) {
  sid <- response$session_id
  if (!is.null(sid) && nzchar(sid) && !identical(sid, con$session_id)) {
    zuspark_abort(
      "zuspark_session_error",
      sprintf(
        "The server answered for session %s, not %s.",
        sid,
        con$session_id
      )
    )
  }
  server <- response$server_side_session_id
  if (is.null(server) || !nzchar(server)) {
    return(invisible())
  }
  if (is.null(con$server_side_session_id)) {
    con$server_side_session_id <- server
  } else if (!identical(server, con$server_side_session_id)) {
    zuspark_abort(
      "zuspark_session_error",
      sprintf(
        "The server-side session changed from %s to %s: the server lost this session. Reconnect with `spark_connect()`.",
        con$server_side_session_id,
        server
      )
    )
  }
  invisible()
}

version_rpc <- function(con) {
  request <- c(session_fields(con), list(spark_version = list()))
  response <- spark_rpc(
    con,
    "AnalyzePlan",
    request,
    "spark.connect.AnalyzePlanRequest",
    "spark.connect.AnalyzePlanResponse"
  )
  observe_session(con, response)
  response$spark_version$version %||% ""
}

# The version's leading major.minor.patch, a missing patch read as 0:
# "3.5.0-SNAPSHOT", "3.5.0.dev0" and "4.0.0." are 3.5.0 and 4.0.0, where
# numeric_version() over the whole text read the last two as unknown or
# as older (#144, #118). Anything else is an unknown version.
check_server_version <- function(con) {
  version <- con$spark_version
  lead <- regmatches(version, regexpr("^[0-9]+\\.[0-9]+(\\.[0-9]+)?", version))
  number <- if (length(lead)) {
    numeric_version(
      if (grepl("^[0-9]+\\.[0-9]+$", lead)) paste0(lead, ".0") else lead
    )
  }
  if (is.null(number) || number < "3.5.0") {
    # spark_connect() releases the session and closes the channel.
    zuspark_abort(
      "zuspark_version_error",
      sprintf(
        "The server runs Spark %s; zuspark needs Spark 3.5.0 or later.",
        if (nzchar(version)) version else "of an unknown version"
      ),
      version = version
    )
  }
  invisible()
}

release_session <- function(
  con,
  allow_reconnect = FALSE,
  deadline = con$deadline
) {
  request <- c(
    session_fields(con, observed = FALSE),
    list(allow_reconnect = allow_reconnect)
  )
  tryCatch(
    {
      response <- spark_rpc(
        con,
        "ReleaseSession",
        request,
        "spark.connect.ReleaseSessionRequest",
        "spark.connect.ReleaseSessionResponse",
        deadline = deadline
      )
      observe_session(con, response)
    },
    # Spark 3.5 has no ReleaseSession: the server drops the idle session
    # itself, so this is "not available", not a failure.
    zugrpc_error_unimplemented = function(e) NULL
  )
  invisible()
}

close_connection <- function(con) {
  close_channel(con$channel_key)
}

# Ends this process's use of a connection: every copy of it here sees it
# released, and the channel is closed and dropped. The state stays in the
# registry, without the channel, while a copy holds it, so that each says
# "released"; finalize_connection() removes it.
close_channel <- function(key) {
  state <- registry_state(key)
  if (is.null(state)) {
    return(invisible())
  }
  state$released <- TRUE
  if (!is.null(state$channel)) {
    try(zugrpc::grpc_close(state$channel), silent = TRUE)
    state$channel <- NULL
  }
  invisible()
}

# The connections' state, by key; see spark_connect(). One environment
# per connection made in this R process, shared by every copy of the
# connection here, the original and those unserialize() made (#141): the
# zugrpc channel, the process that connected (#138), whether the session
# was released, and the copies that hold it. It is never serialised: the
# connection carries only the key.
channels <- new.env(parent = emptyenv())

new_connection_state <- function(key, channel) {
  state <- new.env(parent = emptyenv())
  state$channel <- channel
  state$pid <- Sys.getpid()
  state$released <- FALSE
  state$holders <- list()
  channels[[key]] <- state
  state
}

registry_state <- function(key) {
  if (!is.character(key) || length(key) != 1L || is.na(key)) {
    return(NULL)
  }
  channels[[key]]
}

# The connection's state in this R process, or NULL when it has none here:
# it was made in another R session, or every copy of it here is gone. A
# copy that unserialize() made in this session is a holder from its first
# use, so that the session outlives the original while the copy is in use;
# R runs no code when the copy is made, so a copy never used is not one
# (#141, design §7.2).
connection_state <- function(con, hold = TRUE) {
  state <- registry_state(con$channel_key)
  if (!is.null(state) && hold && !is_holder(con, state)) {
    hold_connection(con, state)
  }
  state
}

# Each holder carries a token, an empty environment: a copy that
# unserialize() made carries a copy of it, which is not identical() to
# the one in the registry.
hold_connection <- function(con, state) {
  token <- new.env(parent = emptyenv())
  con$holder <- token
  state$holders <- c(state$holders, list(token))
  reg.finalizer(con, finalize_connection)
  invisible(con)
}

is_holder <- function(con, state) {
  token <- con$holder
  is.environment(token) &&
    any(vapply(state$holders, identical, logical(1), token))
}

# TRUE when the connection is not open here: released, or not in this R
# session at all.
is_released <- function(con) {
  state <- connection_state(con)
  is.null(state) || state$released
}

connection_channel <- function(con) {
  state <- connection_state(con)
  if (is.null(state) || is.null(state$channel)) {
    zuspark_abort(
      "zuspark_session_error",
      "This connection has no channel in this R session: it was closed, or made in another session. Reconnect with `spark_connect()`."
    )
  }
  state$channel
}

# Called when a holder is collected. The last one releases the session,
# best effort as PySpark's (a short deadline, and never an error from a
# finalizer), closes the channel and removes the state. In a forked child
# it does nothing: the session, and the connection the child inherited,
# are the parent's (#138).
finalize_connection <- function(con) {
  state <- connection_state(con, hold = FALSE)
  if (is.null(state) || !identical(state$pid, Sys.getpid())) {
    return(invisible())
  }
  token <- con$holder
  others <- Filter(function(h) !identical(h, token), state$holders)
  if (length(others)) {
    state$holders <- others
    return(invisible())
  }
  if (!state$released) {
    try(release_session(con, deadline = cleanup_deadline(con)), silent = TRUE)
    close_connection(con)
  }
  rm(list = con$channel_key, envir = channels)
  invisible()
}

check_connection <- function(con) {
  if (!inherits(con, "zuspark_connection")) {
    zuspark_abort(
      "zuspark_error",
      "`con` must be a connection from `spark_connect()`."
    )
  }
  invisible(con)
}

check_open <- function(con) {
  check_connection(con)
  state <- connection_state(con)
  if (is.null(state)) {
    # Made in another R session, or every copy here is gone (#26, #141).
    connection_channel(con)
  }
  if (state$released) {
    zuspark_abort(
      "zuspark_session_error",
      "This session was released by `spark_disconnect()`. Reconnect with `spark_connect()`."
    )
  }
  invisible(con)
}

# PySpark's client type: the user agent, then the client, protocol, system
# and language versions, space-separated. Only the user agent is limited,
# to 2048 characters once percent-encoded.
client_type <- function(user_agent = NULL) {
  if (is.null(user_agent)) {
    # Empty is unset, as SPARK_USER is in default_user_id() (#144).
    env <- Sys.getenv("SPARK_CONNECT_USER_AGENT")
    user_agent <- utf8_text(
      if (nzchar(env)) env else "zuspark",
      "SPARK_CONNECT_USER_AGENT",
      "zuspark_url_error",
      "user_agent"
    )
  }
  # paste() below would translate latin1 to the locale's encoding (#133).
  user_agent <- utf8_text(
    user_agent,
    "`user_agent`",
    "zuspark_url_error",
    "user_agent"
  )
  encoded <- quoted_length(user_agent)
  if (encoded > 2048L) {
    zuspark_abort(
      "zuspark_url_error",
      sprintf(
        # PySpark's wording, hence the quotes rather than backticks.
        "'user_agent' must not exceed 2048 characters after URL escaping; it has %d.",
        encoded
      ),
      part = "user_agent"
    )
  }
  paste(
    user_agent,
    paste0("zuspark/", utils::packageVersion("zuspark")),
    paste0("spark/", sub("^v", "", descriptor_version()[["spark"]])),
    paste0("os/", tolower(Sys.info()[["sysname"]])),
    paste0("r/", getRversion())
  )
}

# The length of Python's urllib.parse.quote(x), which PySpark limits:
# letters, digits, '_.-~' and '/' are kept, and every other byte of the
# UTF-8 text is written as %XX (#117). utils::URLencode(reserved = TRUE)
# also escapes '/', and counts a latin1 byte once.
quoted_length <- function(x) {
  bytes <- as.integer(charToRaw(enc2utf8(x)))
  kept <- bytes %in% c(utf8ToInt("_.-~/"), 48:57, 65:90, 97:122)
  sum(kept) + 3L * sum(!kept)
}

default_user_id <- function() {
  for (var in c("SPARK_USER", "USER")) {
    value <- Sys.getenv(var)
    if (nzchar(value)) {
      return(value)
    }
  }
  # Windows sets neither.
  Sys.info()[["user"]]
}

new_uuid <- function() {
  as.character(zuid::uuid(version = 4))
}

append_url_params <- function(url, params) {
  if (!length(params)) {
    return(url)
  }
  keys <- names(params)
  if (is.null(keys) || any(!nzchar(keys))) {
    url_abort(
      "parameter",
      "Parameters in `...` must be named, such as `token = \"...\"`."
    )
  }
  # A key is written as given (keys are not percent-decoded), so one that
  # would end the parameter, the path or the string can't be written.
  bad_key <- grepl("[;=/?#]", keys)
  if (any(bad_key)) {
    url_abort(
      "parameter",
      sprintf(
        "Parameter name '%s' in `...` can't contain ';', '=', '/', '?' or '#'; pass it in `headers`.",
        keys[bad_key][[1L]]
      )
    )
  }
  values <- vapply(
    params,
    function(v) {
      text <- scalar_text(v)
      if (is.null(text)) {
        url_abort(
          "parameter",
          "Each parameter in `...` must be a single string, number or logical."
        )
      }
      text
    },
    character(1)
  )
  # Percent-encoded as UTF-8, as the parser decodes them (#133).
  values <- utf8_text(
    values,
    "A parameter in `...`",
    "zuspark_url_error",
    "parameter"
  )
  params_tail <- paste0(
    ";",
    keys,
    "=",
    vapply(values, utils::URLencode, "", reserved = TRUE),
    collapse = ""
  )
  # Parameters follow the path's ';', and go before a query or fragment,
  # which the parser drops (#128); a URL without a path gets "/".
  end <- regexpr("[?#]", url)
  head <- if (end > 0L) substr(url, 1L, end - 1L) else url
  tail <- if (end > 0L) substr(url, end, nchar(url)) else ""
  if (!grepl("/", substr(head, 6L, nchar(head)), fixed = TRUE)) {
    head <- paste0(head, "/")
  }
  paste0(head, params_tail, tail)
}

# The headers sent on every call: the string's unreserved parameters,
# then `headers`. The bearer token is not one of them: see
# connection_credentials().
connection_metadata <- function(u, headers = NULL) {
  check_header_text(c(u$headers, check_headers(headers)))
}

# The token, as PySpark's access-token credentials send it, or an
# `authorization` header of the caller's own, becomes zugrpc call
# credentials: zugrpc refuses `authorization` in a channel's headers, which
# are saved with the channel (#163). Like zugrpc, zuspark sends credentials
# only over TLS or to the loopback host.
connection_credentials <- function(u, metadata) {
  is_auth <- tolower(names(metadata)) == "authorization"
  if (!is.null(u$token) && any(is_auth)) {
    url_abort(
      "headers",
      "Both `token` and an 'authorization' header are given: pass only one."
    )
  }
  if (sum(is_auth) > 1L) {
    url_abort("headers", "Header 'authorization' is given more than once.")
  }
  value <- if (!is.null(u$token)) {
    paste("Bearer", u$token)
  } else if (any(is_auth)) {
    unname(metadata[is_auth])
  }
  if (is.null(value)) {
    return(NULL)
  }
  if (
    !u$tls &&
      !u$host %in% c("localhost", "[::1]") &&
      !grepl("^127\\.[0-9]{1,3}\\.[0-9]{1,3}\\.[0-9]{1,3}$", u$host)
  ) {
    url_abort(
      "use_ssl",
      "Credentials are sent only over TLS or to localhost: add 'use_ssl=true' to the connection string."
    )
  }
  if (!is.null(u$token)) {
    zugrpc::grpc_bearer_token(u$token)
  } else {
    zugrpc::grpc_call_credentials(function(method) c(authorization = value))
  }
}

# A header zugrpc can send: the name letters, digits, '_', '.' or '-',
# not one gRPC or HTTP/2 reserves and not a -bin name, whose value would
# have to be bytes; the value printable ASCII. zugrpc refuses the rest
# with its own error class (#103); zuspark names the header instead.
grpc_reserved_headers <- c(
  "te",
  "content-type",
  "content-length",
  "accept-encoding",
  "connection",
  "keep-alive",
  "proxy-connection",
  "transfer-encoding",
  "upgrade",
  "host"
)

check_header_text <- function(headers) {
  keys <- tolower(names(headers))
  bad_name <- !grepl("^[0-9a-z_.-]+$", keys) |
    startsWith(keys, "grpc-") |
    endsWith(keys, "-bin") |
    keys %in% grpc_reserved_headers
  bad_value <- !grepl(
    "^[\\x20-\\x7E]*\\z",
    headers,
    perl = TRUE,
    useBytes = TRUE
  )
  bad <- bad_name | bad_value
  if (any(bad)) {
    url_abort(
      "headers",
      sprintf(
        "Header '%s' can't be sent: a name must be letters, digits, '_', '.' or '-', not one gRPC reserves or a -bin name, and a value printable ASCII.",
        names(headers)[bad][[1L]]
      )
    )
  }
  # gRPC names are case-insensitive, and zugrpc refuses one given twice.
  repeated <- duplicated(tolower(names(headers)))
  if (any(repeated)) {
    url_abort(
      "headers",
      sprintf(
        "Header '%s' is given more than once.",
        names(headers)[repeated][[1L]]
      )
    )
  }
  headers
}

# NULL, or a single non-empty string.
check_text_arg <- function(x, name) {
  if (!is.null(x) && !is_string(x)) {
    url_abort(
      name,
      sprintf("`%s` must be NULL or a single non-empty string.", name)
    )
  }
  invisible(x)
}

# NULL, or a positive, finite number of seconds (Inf is refused here, not
# at the first call, #144): the budget of each call, counted
# afresh for each. A date-time is refused: zugrpc reads one as the instant
# the call ends, so stored on the connection it would end every call made
# after it, the releases included (#139).
check_deadline <- function(deadline) {
  ok <- is.null(deadline) ||
    (is.numeric(deadline) &&
      !is.object(deadline) &&
      length(deadline) == 1L &&
      is.finite(deadline) &&
      deadline > 0)
  if (!ok) {
    url_abort(
      "deadline",
      "`deadline` must be NULL or a positive, finite number of seconds, the budget of each call; not a date-time."
    )
  }
  invisible(deadline)
}

# The deadline of a call made to clean up, best effort, whose failure the
# caller never sees: a release, or the Interrupt after an R interrupt. 5 s,
# as the finaliser's, or the connection's own when that is shorter (#139,
# #147).
cleanup_deadline <- function(con) {
  min(con$deadline, 5)
}

# `headers` as a named character vector. A list is taken only when each
# element is one string, with the list's own names: unlist() would name
# list(x = c("a", "b")) x1 and x2, and coerce numbers (#131).
check_headers <- function(headers) {
  if (
    is.null(headers) ||
      (!length(headers) && (is.character(headers) || is.list(headers)))
  ) {
    return(character())
  }
  if (is.list(headers) && !is.object(headers)) {
    single <- vapply(
      headers,
      function(h) is.character(h) && length(h) == 1L,
      logical(1)
    )
    if (!all(single)) {
      url_abort(
        "headers",
        "Each element of a `headers` list must be a single string."
      )
    }
    headers <- stats::setNames(
      vapply(
        headers,
        function(h) as.character(unclass(h)),
        character(1),
        USE.NAMES = FALSE
      ),
      names(headers)
    )
  }
  keys <- names(headers)
  if (
    !is.character(headers) || is.null(keys) || anyNA(keys) || any(!nzchar(keys))
  ) {
    url_abort("headers", "`headers` must be a named character vector.")
  }
  stats::setNames(as.character(headers), keys)
}
