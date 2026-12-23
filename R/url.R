# The sc:// connection string (design §7.1), as PySpark's
# DefaultChannelBuilder reads it: the scheme is checked, the path must be
# empty, parameters follow the first ';' of the path as key=value pairs,
# percent-decoded and case-sensitive. Reserved parameters configure the
# channel and the session; every other parameter becomes a header sent on
# every call (D12).

spark_url_reserved <- c(
  "token",
  "use_ssl",
  "user_id",
  "user_agent",
  "session_id",
  "grpc_max_message_size",
  "grpc_keepalive_enabled",
  "grpc_keepalive_time_ms",
  "grpc_keepalive_timeout_ms",
  "grpc_keepalive_without_calls"
)

# PySpark's wording, kept word for word (design §7.1): its four
# INVALID_CONNECT_URL messages are the test cases, so restyling them would
# break the parity they check.
spark_url_hint <- "Please update the URL to follow the correct format, e.g., 'sc://hostname:port'."

url_abort <- function(part, message) {
  zuspark_abort("zuspark_url_error", message, part = part)
}

# Returns a list: host, port, url (the http:// or https:// address for
# zugrpc), tls, token, user_id, user_agent, session_id, max_message,
# keepalive, headers and params (every parameter, as given).
parse_spark_url <- function(url) {
  if (!is_string(url, empty_ok = TRUE)) {
    url_abort("url", "The connection string must be a single string.")
  }
  url <- utf8_text(url, "The connection string", "zuspark_url_error", "url")
  if (substr(url, 1L, 5L) != "sc://") {
    url_abort(
      "scheme",
      paste("The URL must start with 'sc://'.", spark_url_hint)
    )
  }
  rest <- substr(url, 6L, nchar(url))
  # A query or fragment is not part of the grammar; like Python's parser,
  # drop it before splitting the authority from the path.
  rest <- sub("[?#].*$", "", rest)
  slash <- regexpr("/", rest, fixed = TRUE)
  if (slash > 0L) {
    authority <- substr(rest, 1L, slash - 1L)
    path <- substr(rest, slash, nchar(rest))
  } else {
    authority <- rest
    path <- ""
  }

  # Python's urlparse() takes parameters from after the first ';' of the
  # path's last segment, so a '/' after the ';' leaves the path non-empty
  # (#110): '/;token=a/b' is a path, not a token.
  params_text <- ""
  if (nzchar(path)) {
    last_slash <- max(gregexpr("/", path, fixed = TRUE)[[1L]])
    semi <- regexpr(";", substr(path, last_slash, nchar(path)), fixed = TRUE)
    if (semi > 0L) {
      at <- last_slash + semi - 1L
      params_text <- substr(path, at + 1L, nchar(path))
      path <- substr(path, 1L, at - 1L)
    }
  }
  if (nzchar(path) && path != "/") {
    url_abort(
      "path",
      sprintf("The path component '%s' must be empty. %s", path, spark_url_hint)
    )
  }

  params <- parse_url_params(params_text)
  hostport <- parse_authority(authority, url)
  spark_url_settings(hostport$host, hostport$port, params)
}

parse_url_params <- function(text) {
  params <- character()
  if (!nzchar(text)) {
    return(params)
  }
  # PySpark's split(";") and split("="), which keep empty pieces:
  # strsplit() drops a trailing one, so "a=1;" would be one parameter and
  # "token=abc=" a pair (#129). A pair has exactly one '='.
  for (p in split_keep_empty(text, ";")) {
    kv <- split_keep_empty(p, "=")
    if (length(kv) != 2L) {
      url_abort(
        "parameter",
        sprintf(
          paste(
            "Parameter '%s' should be provided as a key-value pair separated",
            "by an equal sign (=). Please update the parameter to follow the",
            "correct format, e.g., 'key=value'."
          ),
          # Only the key: a value, such as a token with '=' padding, may
          # be a credential.
          sub("=.*$", "", p)
        )
      )
    }
    # PySpark keeps an empty name, which no header can have.
    if (!nzchar(kv[[1L]])) {
      url_abort(
        "parameter",
        "A parameter has an empty name: write it as 'key=value'."
      )
    }
    params[[kv[[1L]]]] <- url_decode(kv[[1L]], kv[[2L]])
  }
  params
}

# Python's str.split(sep): every piece, empty ones included, so that
# "a;" is two pieces and "" one.
split_keep_empty <- function(text, sep) {
  pieces <- strsplit(paste0(text, sep, "x"), sep, fixed = TRUE)[[1L]]
  pieces[-length(pieces)]
}

# Percent-decodes a parameter's value. utils::URLdecode() turns an invalid
# escape into a warning and a changed value, and %00 into an empty one; a
# token changed that way would still be sent, so both are refused.
url_decode <- function(key, value) {
  escapes <- regmatches(value, gregexpr("%.{0,2}", value))[[1L]]
  if (
    any(!grepl("^%[0-9A-Fa-f]{2}$", escapes)) || any(tolower(escapes) == "%00")
  ) {
    url_abort(
      "parameter",
      sprintf(
        "Parameter '%s' has an invalid percent-escape; write '%%' as '%%25'.",
        key
      )
    )
  }
  # URLdecode() returns bytes marked as native; they are meant as UTF-8,
  # as Python's unquote() reads them (#133).
  value <- utils::URLdecode(value)
  if (!validUTF8(value)) {
    url_abort(
      "parameter",
      sprintf("Parameter '%s' has percent-escapes that are not UTF-8.", key)
    )
  }
  Encoding(value) <- "UTF-8"
  value
}

parse_authority <- function(authority, url) {
  # User information before '@' is not part of the grammar; Python drops it
  # from the host name, and so does zuspark.
  authority <- sub("^.*@", "", authority)
  port <- NULL
  bracketed <- startsWith(authority, "[")
  if (bracketed) {
    close_bracket <- regexpr("]", authority, fixed = TRUE)
    host <- if (close_bracket > 0L) {
      substr(authority, 2L, close_bracket - 1L)
    } else {
      ""
    }
    port_text <- if (close_bracket > 0L) {
      substr(authority, close_bracket + 1L, nchar(authority))
    } else {
      ""
    }
    if (startsWith(port_text, ":")) {
      port <- substr(port_text, 2L, nchar(port_text))
    } else if (nzchar(port_text)) {
      # Python: "Invalid IPv6 URL" (#110).
      url_abort(
        "host",
        sprintf(
          "The IPv6 address in '%s' is followed by '%s', not a port. %s",
          redact_url(url),
          port_text,
          spark_url_hint
        )
      )
    }
  } else {
    colon <- regexpr(":", authority, fixed = TRUE)
    if (colon > 0L) {
      host <- substr(authority, 1L, colon - 1L)
      port <- substr(authority, colon + 1L, nchar(authority))
    } else {
      host <- authority
    }
  }
  if (!nzchar(host)) {
    url_abort(
      "host",
      sprintf(
        "Hostname is missing in the URL: '%s'. %s",
        redact_url(url),
        spark_url_hint
      )
    )
  }
  # The host names and IPv6 literals zugrpc takes; Python's parser takes
  # anything, so a name such as 'h;a=1' or an IDN would reach zugrpc and
  # raise its argument error (#103). An IPv6 zone id is not taken either.
  pattern <- if (bracketed) {
    "^[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*$"
  } else {
    "^[A-Za-z0-9_.-]+$"
  }
  if (!grepl(pattern, host)) {
    url_abort(
      "host",
      sprintf(
        "The host '%s' must be a name of letters, digits, '.', '_' and '-', or an IPv6 address in brackets. %s",
        host,
        spark_url_hint
      )
    )
  }
  host <- tolower(host)
  if (grepl(":", host, fixed = TRUE)) {
    host <- paste0("[", host, "]")
  }

  if (is.null(port) || !nzchar(port)) {
    port <- 15002L
  } else if (
    !grepl("^[0-9]+$", port) || as.numeric(port) > 65535 || as.numeric(port) < 1
  ) {
    # Python takes port 0, which zugrpc refuses: nothing listens there
    # (#119).
    url_abort(
      "port",
      sprintf(
        "The port '%s' is not a number from 1 to 65535. %s",
        port,
        spark_url_hint
      )
    )
  } else {
    port <- as.integer(port)
  }
  list(host = host, port = port)
}

spark_url_settings <- function(host, port, params) {
  get <- function(key) if (key %in% names(params)) params[[key]] else NULL

  token <- get("token")
  if (is.null(token)) {
    env <- Sys.getenv("SPARK_CONNECT_AUTHENTICATE_TOKEN")
    if (nzchar(env)) token <- env
  }
  if (!is.null(token) && !nzchar(token)) {
    url_abort(
      "token",
      "Parameter 'token' is empty: give a token, or leave the parameter out."
    )
  }
  if (!is.null(token)) {
    check_token(token)
  }
  use_ssl <- identical(tolower(get("use_ssl") %||% ""), "true")
  # PySpark: a token makes the channel secure, but to localhost without
  # use_ssl it uses local credentials, which send the token in the clear.
  tls <- use_ssl || (!is.null(token) && host != "localhost")

  session_id <- get("session_id")
  if (!is.null(session_id)) {
    check_session_id(session_id)
  }
  # Checked as the arguments are, whichever one wins (#144).
  for (key in c("user_id", "user_agent")) {
    value <- get(key)
    if (!is.null(value) && !is_string(value)) {
      url_abort(
        key,
        sprintf(
          "Parameter '%s' is empty: give a value, or leave the parameter out.",
          key
        )
      )
    }
  }

  # zugrpc's ranges, checked here so that a value outside them is a
  # zuspark_url_error, not zugrpc's argument error (#103): max_message is
  # 0 to 2^32 - 1 bytes, and grpc_keepalive() takes 0.001 to 2147483.647
  # seconds. The keepalive times are checked even with keepalive off, as
  # every other part of the string is.
  max_message <- url_number(
    params,
    "grpc_max_message_size",
    128 * 1024^2,
    4294967295,
    "bytes"
  )
  time_ms <- url_number(
    params,
    "grpc_keepalive_time_ms",
    60000,
    2147483647,
    "milliseconds"
  )
  timeout_ms <- url_number(
    params,
    "grpc_keepalive_timeout_ms",
    20000,
    2147483647,
    "milliseconds"
  )
  keepalive <- if (
    !identical(tolower(get("grpc_keepalive_enabled") %||% ""), "false")
  ) {
    zugrpc::grpc_keepalive(time = time_ms / 1000, timeout = timeout_ms / 1000)
  }

  list(
    host = host,
    port = port,
    url = sprintf("%s://%s:%d", if (tls) "https" else "http", host, port),
    tls = tls,
    token = token,
    user_id = get("user_id"),
    user_agent = get("user_agent"),
    session_id = session_id,
    max_message = max_message,
    keepalive = keepalive,
    headers = params[!names(params) %in% spark_url_reserved],
    params = params
  )
}

# A whole number of `unit` from 1 to `max`.
url_number <- function(params, key, default, max, unit) {
  if (!key %in% names(params)) {
    return(default)
  }
  value <- suppressWarnings(as.numeric(params[[key]]))
  if (is.na(value) || value < 1 || value > max || value != round(value)) {
    url_abort(
      "parameter",
      sprintf(
        "Parameter '%s' must be a whole number of %s from 1 to %s, not '%s'.",
        key,
        unit,
        sprintf("%.0f", max),
        params[[key]]
      )
    )
  }
  value
}

# A bearer token zugrpc can send: printable ASCII, and no space at either
# end, which a server would trim from the header (#103).
check_token <- function(token) {
  if (
    !grepl(
      "^[\\x21-\\x7E]([\\x20-\\x7E]*[\\x21-\\x7E])?\\z",
      token,
      perl = TRUE,
      useBytes = TRUE
    )
  ) {
    url_abort(
      "token",
      "The token must be printable ASCII, with no space or line break at either end."
    )
  }
  invisible(token)
}

uuid_pattern <- "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"

check_session_id <- function(session_id) {
  if (!is_string(session_id) || !grepl(uuid_pattern, session_id)) {
    # One line, whatever the length (#144).
    shown <- if (is.character(session_id) && length(session_id) == 1L) {
      sprintf("'%s'", session_id)
    } else {
      sprintf(
        "a %s vector of length %d",
        typeof(session_id),
        length(session_id)
      )
    }
    url_abort(
      "session_id",
      sprintf("Parameter 'session_id' must be a UUID, not %s.", shown)
    )
  }
  invisible(session_id)
}

# The connection string for display: the token's value never prints.
# The string as it may be printed: no user information before the host,
# and no value of `token` or of any parameter sent as a header, which may
# be a credential such as `authorization` or an API key (#36). The other
# reserved parameters configure the channel and stay readable.
redact_url <- function(url) {
  # The parser's rule (#132): the authority runs to the first '/', '?' or
  # '#', and its user information to the last '@' in it.
  if (startsWith(url, "sc://")) {
    rest <- substr(url, 6L, nchar(url))
    end <- regexpr("[/?#]", rest)
    authority <- if (end > 0L) substr(rest, 1L, end - 1L) else rest
    at <- regexpr("@[^@]*$", authority)
    if (at > 0L) {
      url <- paste0("sc://", substr(rest, at + 1L, nchar(rest)))
    }
  }
  parts <- strsplit(url, ";", fixed = TRUE)[[1L]]
  if (length(parts) < 2L) {
    return(url)
  }
  params <- parts[-1L]
  keys <- sub("=.*$", "", params)
  secret <- grepl("=", params, fixed = TRUE) &
    !keys %in% setdiff(spark_url_reserved, "token")
  params[secret] <- paste0(keys[secret], "=<redacted>")
  paste(c(parts[[1L]], params), collapse = ";")
}
