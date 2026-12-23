# Errors (design §8). zugrpc raises a condition for a non-OK status, a
# transport failure or an interrupt; zuspark turns it into one of its own
# classes, keeping zugrpc's classes after `zuspark_error`, so that code
# matching zugrpc's classes, such as the reattach loop, still sees them.
#
# A failed call carries google.rpc.Status in grpc-status-details-bin, which
# zugrpc decodes; Spark puts one ErrorInfo in it, domain org.apache.spark,
# with metadata keys classes (JSON array), errorClass, errorId,
# messageParameters (JSON object) and sqlState.

lost_session_classes <- paste0(
  "INVALID_HANDLE.",
  c("SESSION_CHANGED", "SESSION_CLOSED", "SESSION_NOT_FOUND")
)

as_zuspark_error <- function(e, con = NULL) {
  if (inherits(e, "zuspark_error") || !inherits(e, "zugrpc_error")) {
    return(e)
  }
  info <- spark_error_info(e)
  status <- e$grpc_status %||% NA_character_
  if (inherits(e, "zugrpc_error_interrupt")) {
    # An R interrupt during a call that is not a stream read (a schema, a
    # setting, connecting): the call was cancelled; only a stream read also
    # asks the server to stop the job (design §7.9, #33).
    cnd_class <- "zuspark_interrupt_error"
    message <- "Interrupted: the call was cancelled."
    fields <- list(interrupted_ids = character(), operation_id = NA_character_)
  } else if (!is.null(info)) {
    meta <- info$metadata
    # Spark's metadata is a map of strings; anything else is NA (#148).
    meta_value <- function(key) {
      i <- match(key, names(meta))
      string_or_na(if (!is.na(i)) meta[[i]])
    }
    # A server that no longer holds the session, after a restart
    # (SESSION_CHANGED), a release or an unknown id (SESSION_CLOSED,
    # SESSION_NOT_FOUND), is the event zuspark's own id check reports:
    # one class for both, with Spark's fields kept (#155).
    cnd_class <- if (meta_value("errorClass") %in% lost_session_classes) {
      "zuspark_session_error"
    } else {
      "zuspark_sql_error"
    }
    message <- trimws(
      e$grpc_message %||% e$details$message %||% conditionMessage(e)
    )
    fields <- list(
      error_class = meta_value("errorClass"),
      sql_state = meta_value("sqlState"),
      message_parameters = parse_json_strings(meta_value("messageParameters")),
      classes = parse_json_strings(meta_value("classes")),
      error_id = meta_value("errorId"),
      reason = string_or_na(info$reason)
    )
  } else {
    cnd_class <- "zuspark_rpc_error"
    message <- conditionMessage(e)
    fields <- list()
  }
  cnd <- errorCondition(
    message,
    class = c(
      cnd_class,
      "zuspark_error",
      setdiff(class(e), c("error", "condition"))
    ),
    call = NULL
  )
  cnd[names(fields)] <- fields
  cnd$grpc_status <- status
  cnd$parent <- e
  # So that spark_error_details(err) can ask the same session.
  if (cnd_class == "zuspark_sql_error") {
    cnd$con <- con
  }
  cnd
}

# Spark's ErrorInfo, domain org.apache.spark, among the status details of
# zugrpc condition `e`, or NULL. Any detail may be of another type or
# domain, Spark's need not be the first, and the status is the server's,
# so its shape is checked before each `$` (#148).
spark_error_info <- function(e) {
  status <- e$details
  details <- if (is.list(status)) status$details
  if (!is.list(details)) {
    return(NULL)
  }
  for (i in which(names(details) == "ErrorInfo")) {
    info <- details[[i]]
    if (is.list(info) && identical(info$domain, "org.apache.spark")) {
      return(info)
    }
  }
  NULL
}

string_or_na <- function(x) {
  if (is.character(x) && length(x) == 1L) x else NA_character_
}

# Evaluates `expr`, raising any zugrpc condition as zuspark's.
with_zuspark_errors <- function(expr, con = NULL) {
  tryCatch(expr, zugrpc_error = function(e) stop(as_zuspark_error(e, con)))
}

#' Spark's full account of an error
#'
#' A `zuspark_sql_error` carries Spark's error class, SQLSTATE, message
#' parameters and the exception's class hierarchy. `spark_error_details()`
#' asks the server for the rest, through `FetchErrorDetails`: every
#' exception in the cause chain, with its stack trace and the places in the
#' query it points at. The server keeps these only for a while, and only
#' when `spark.sql.connect.enrichError.enabled` is on (the default).
#'
#' @param err A `zuspark_sql_error`, as caught with `tryCatch()`.
#' @param con The connection to ask; by default the one the error came
#'   from.
#' @return A list with one element per exception, the root first. Each is a
#'   list of `type` (the class hierarchy), `message`, `error_class`,
#'   `sql_state`, `message_parameters`, `cause` (the index of its cause in
#'   the list, or `NA`), `stack` (a data frame of `class`, `method`, `file`
#'   and `line`) and `contexts` (a data frame of the query fragments).
#'   When the server no longer holds the details, `spark_error_details()`
#'   raises a `zuspark_error` instead.
#' @export
#' @examplesIf nzchar(Sys.getenv("SPARK_REMOTE"))
#' con <- spark_connect()
#' err <- tryCatch(
#'   spark_sql(con, "SELECT * FROM no_such_table"),
#'   error = identity
#' )
#' err$error_class
#' details <- spark_error_details(err)
#' details[[1]]$message
#' spark_disconnect(con)
spark_error_details <- function(err, con = err$con) {
  if (!inherits(err, "zuspark_sql_error")) {
    zuspark_abort("zuspark_error", "`err` must be a `zuspark_sql_error`.")
  }
  check_open(con)
  id <- err$error_id
  if (is.null(id) || (length(id) == 1L && is.na(id))) {
    zuspark_abort(
      "zuspark_error",
      "This error has no error id: the server keeps details only with `spark.sql.connect.enrichError.enabled` on."
    )
  }
  # One the caller changed, say: a zuspark_error, not R's own (#144).
  if (!is_string(id)) {
    zuspark_abort(
      "zuspark_error",
      "The error's `error_id` must be a single, non-empty string."
    )
  }
  request <- c(session_fields(con), list(error_id = err$error_id))
  response <- tryCatch(
    spark_rpc(
      con,
      "FetchErrorDetails",
      request,
      "spark.connect.FetchErrorDetailsRequest",
      "spark.connect.FetchErrorDetailsResponse"
    ),
    # Spark 3.5 has no FetchErrorDetails (design §7.2).
    zugrpc_error_unimplemented = function(e) {
      # The same classes, zugrpc's included, with a message that says why
      # (#56).
      stop(errorCondition(
        "This server cannot give error details (it predates Spark 4.0).",
        class = setdiff(class(e), c("error", "condition")),
        call = NULL,
        grpc_status = e$grpc_status,
        parent = e
      ))
    }
  )
  observe_session(con, response)
  errors <- response$errors
  # The server keeps details only for a while, and answers an id it has
  # dropped with no errors at all.
  if (!length(errors)) {
    zuspark_abort(
      "zuspark_error",
      sprintf("The server no longer holds details for error %s.", err$error_id),
      error_id = err$error_id
    )
  }
  # root_error_idx and each cause_idx index `errors`; one that does not
  # would make a phantom entry or a cause that points nowhere (#148).
  n <- length(errors)
  check_index <- function(i) {
    if (
      !is.numeric(i) ||
        length(i) != 1L ||
        is.na(i) ||
        i < 0 ||
        i >= n ||
        i != trunc(i)
    ) {
      zuspark_abort(
        "zuspark_protocol_error",
        sprintf(
          "The server's error details point at an error that is not among the %d it sent.",
          n
        )
      )
    }
  }
  root <- response$root_error_idx %||% 0
  check_index(root)
  for (e in errors) {
    if (!is.null(e$cause_idx)) check_index(e$cause_idx)
  }
  error_order <- c(root, setdiff(seq_along(errors) - 1, root))
  lapply(errors[error_order + 1], function(e) error_detail(e, error_order))
}

# `field` of every element of `xs`, as a vector of `type`; `default` where
# an element has none.
pluck <- function(xs, field, default, type) {
  vapply(
    xs,
    function(x) as.vector(x[[field]] %||% default, mode = typeof(type)),
    type
  )
}

error_detail <- function(e, error_order) {
  throwable <- e$spark_throwable
  stack <- e$stack_trace
  contexts <- throwable$query_contexts
  cause <- e$cause_idx
  list(
    type = unlist(e$error_type_hierarchy) %||% character(),
    message = e$message %||% "",
    error_class = throwable$error_class %||% NA_character_,
    sql_state = throwable$sql_state %||% NA_character_,
    message_parameters = unlist(throwable$message_parameters) %||% character(),
    cause = if (is.null(cause)) NA_integer_ else match(cause, error_order),
    stack = data.frame(
      class = pluck(stack, "declaring_class", "", character(1)),
      method = pluck(stack, "method_name", "", character(1)),
      file = pluck(stack, "file_name", NA_character_, character(1)),
      line = pluck(stack, "line_number", NA_integer_, integer(1)),
      stringsAsFactors = FALSE
    ),
    contexts = data.frame(
      object_type = pluck(contexts, "object_type", "", character(1)),
      object_name = pluck(contexts, "object_name", "", character(1)),
      start = pluck(contexts, "start_index", NA_integer_, integer(1)),
      stop = pluck(contexts, "stop_index", NA_integer_, integer(1)),
      fragment = pluck(contexts, "fragment", "", character(1)),
      stringsAsFactors = FALSE
    )
  )
}

# A JSON array of strings, or an object of string values, as Spark writes
# classes and messageParameters: a character vector, named for an object,
# repeated names kept. A value that is not a string (null, a number,
# true, an array, an object) is skipped, alone (#130). Empty, NA, or text
# that is not one JSON array or object gives character(0), never an
# error: the text is the server's. Inside a string an escape cut short, a
# lone surrogate or an unknown escape is read leniently, and a \u0000 is
# dropped, since R strings cannot hold it.
parse_json_strings <- function(json) {
  if (!is.character(json) || length(json) != 1L || is.na(json)) {
    return(character())
  }
  cp <- utf8ToInt(enc2utf8(json))
  if (!length(cp) || anyNA(cp)) {
    return(character())
  }
  tryCatch(json_strings(cp), zuspark_json_malformed = function(e) character())
}

json_max_depth <- 64L

# The parser of parse_json_strings(), over the text's code points.
json_strings <- function(cp) {
  n <- length(cp)
  i <- 1L
  malformed <- function() {
    stop(errorCondition(
      "Not one JSON array or object.",
      class = "zuspark_json_malformed"
    ))
  }
  peek <- function() if (i <= n) cp[[i]] else -1L
  skip_ws <- function() {
    while (i <= n && cp[[i]] %in% c(32L, 9L, 10L, 13L)) {
      i <<- i + 1L
    }
  }
  hex_digits <- c(48:57, 65:70, 97:102)
  # The \u escape whose four hex digits start at `i`: its code unit, or NA
  # when they are cut short, after consuming the digits there are.
  code_unit <- function() {
    k <- 0L
    while (k < 4L && i + k <= n && cp[[i + k]] %in% hex_digits) {
      k <- k + 1L
    }
    digits <- cp[seq_len(k) + i - 1L]
    i <<- i + k
    if (k < 4L) NA_integer_ else strtoi(intToUtf8(digits), 16L)
  }
  read_string <- function() {
    i <<- i + 1L
    out <- integer(n)
    k <- 0L
    repeat {
      if (i > n) {
        malformed()
      }
      ch <- cp[[i]]
      i <<- i + 1L
      if (ch == 34L) {
        break
      }
      if (ch == 92L) {
        if (i > n) {
          malformed()
        }
        esc <- cp[[i]]
        i <<- i + 1L
        ch <- switch(
          intToUtf8(esc),
          n = 10L,
          t = 9L,
          r = 13L,
          b = 8L,
          f = 12L,
          u = {
            code <- code_unit()
            # A UTF-16 surrogate pair is one character: \ud83d\ude00.
            if (
              !is.na(code) &&
                code >= 0xD800 &&
                code <= 0xDBFF &&
                i + 1L <= n &&
                cp[[i]] == 92L &&
                cp[[i + 1L]] == 117L
            ) {
              at <- i
              i <<- i + 2L
              low <- code_unit()
              if (!is.na(low) && low >= 0xDC00 && low <= 0xDFFF) {
                code <- 0x10000 + (code - 0xD800) * 0x400 + (low - 0xDC00)
              } else {
                i <<- at
              }
            }
            # An escape cut short, or a lone surrogate, is the replacement
            # character rather than "NA".
            if (is.na(code) || (code >= 0xD800 && code <= 0xDFFF)) {
              0xFFFDL
            } else {
              code
            }
          },
          esc
        )
      }
      if (ch != 0L) {
        k <- k + 1L
        out[[k]] <- ch
      }
    }
    intToUtf8(out[seq_len(k)])
  }
  # A literal or a number, which is skipped.
  skip_scalar <- function() {
    start <- i
    while (
      i <= n && !(cp[[i]] %in% c(44L, 58L, 93L, 125L, 32L, 9L, 10L, 13L))
    ) {
      i <<- i + 1L
    }
    word <- if (i > start) intToUtf8(cp[start:(i - 1L)]) else ""
    number <- "^-?(0|[1-9][0-9]*)([.][0-9]+)?([eE][+-]?[0-9]+)?$"
    if (!(word %in% c("null", "true", "false") || grepl(number, word))) {
      malformed()
    }
  }
  # The value at `i`: a string, or NULL for any other, which is skipped.
  read_value <- function(depth) {
    skip_ws()
    ch <- peek()
    if (ch == 34L) {
      return(read_string())
    }
    if (ch == 91L || ch == 123L) {
      read_container(depth + 1L)
      return(NULL)
    }
    skip_scalar()
    NULL
  }
  # The array or object at `i`: its string values, and their keys.
  read_container <- function(depth) {
    if (depth > json_max_depth) {
      malformed()
    }
    object <- cp[[i]] == 123L
    close <- if (object) 125L else 93L
    i <<- i + 1L
    keys <- character()
    values <- character()
    skip_ws()
    if (peek() == close) {
      i <<- i + 1L
      return(list(keys = keys, values = values))
    }
    repeat {
      key <- NULL
      if (object) {
        skip_ws()
        if (peek() != 34L) {
          malformed()
        }
        key <- read_string()
        skip_ws()
        if (peek() != 58L) {
          malformed()
        }
        i <<- i + 1L
      }
      value <- read_value(depth)
      if (!is.null(value)) {
        values <- c(values, value)
        keys <- c(keys, key)
      }
      skip_ws()
      ch <- peek()
      i <<- i + 1L
      if (ch == close) {
        return(list(keys = keys, values = values))
      }
      if (ch != 44L) malformed()
    }
  }

  skip_ws()
  top <- peek()
  if (top != 91L && top != 123L) {
    malformed()
  }
  out <- read_container(1L)
  skip_ws()
  if (i <= n) {
    malformed()
  }
  if (!length(out$values)) {
    return(character())
  }
  if (top == 123L) {
    names(out$values) <- out$keys
  }
  out$values
}
