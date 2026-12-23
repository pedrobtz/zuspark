# A fake Spark Connect server for the lifecycle tests and DBItest. Where
# local_replay() replays one recorded scenario call by call, this one
# answers any call in any order, so that a connection can be copied,
# dropped, forked or used by DBItest's own code. Its answers are built
# with the descriptors the server's are decoded with, in the shapes Spark
# 4.2.1 records in fixtures/:
#
# - Config, the version, ReleaseSession, ReleaseExecute and Interrupt
#   answer with the request's session id and one server-side id;
# - a statement that starts as a query does (SELECT, WITH, VALUES, FROM,
#   TABLE, or a parenthesis) is echoed back as its own `sql` relation, as
#   Spark answers a query's SqlCommand; any other statement is a command
#   with no rows;
# - executing a relation gives `rows(sql)`, a data frame, as one Arrow
#   batch; the schema of a relation is that data frame's.
#
# The returned environment logs each call: `methods`, `requests`
# decoded, and the `deadlines` the transport was given (NULL for none). With `log_file`, each method is appended to that file as well,
# so that the calls of a forked child reach the parent. `hooks` replaces
# a method's answer: a function (request, default), where `default()` is
# the fake's own answer; a stream's answer is a list of messages, any of
# which may be a condition to signal.

fake_server_side_session_id <- "7a3f2c1e-5b4d-4e6f-8a9b-0c1d2e3f4a5b"

fake_rows_default <- function(sql) data.frame(a = 1L)

local_fake_spark <- function(
  rows = fake_rows_default,
  hooks = list(),
  log_file = NULL,
  env = parent.frame()
) {
  log <- new.env(parent = emptyenv())
  log$methods <- character()
  log$requests <- list()
  log$deadlines <- list()
  transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    request <- zuproto::proto_decode(
      bytes,
      request_types[[method]],
      spark_pool(),
      enums = "character"
    )
    log$methods <- c(log$methods, method)
    log$requests[[length(log$requests) + 1L]] <- request
    log$deadlines[length(log$deadlines) + 1L] <- list(deadline)
    if (!is.null(log_file)) {
      cat(method, "\n", file = log_file, sep = "", append = TRUE)
    }
    default <- function() fake_answer(method, request, rows)
    hook <- hooks[[method]]
    answer <- if (is.null(hook)) default() else hook(request, default)
    if (streaming) replay_stream(answer) else answer
  }
  withr::local_options(zuspark.transport = transport, .local_envir = env)
  log
}

# Connects through the fake. The connection is closed when the calling
# test ends, by its key rather than by a call that holds it, so that the
# test can drop it and have it collected.
fake_connect <- function(..., env = parent.frame()) {
  con <- spark_connect("sc://fake.invalid", user_id = "zuspark", ...)
  defer_close_channel(con$channel_key, env)
  con
}

# A frame of its own, holding only the key, forced: withr keeps the frame
# the deferred call was made in, and an unforced `key` would keep the
# caller's frame, connection included.
defer_close_channel <- function(key, env) {
  force(key)
  withr::defer(close_channel(key), envir = env)
}

# A copy of `x` (a connection, or a query) as unserialize() makes it in
# the same session. In use the transport is zuspark's own function, which
# unserialises as itself; the fake's closure would unserialise with a copy
# of its log, so it is left out and the copy given the same one.
same_session_copy <- function(x) {
  con <- if (inherits(x, "zuspark_connection")) x else x$con
  fake <- con$transport
  con$transport <- NULL
  on.exit(con$transport <- fake)
  copy <- unserialize(serialize(x, NULL))
  if (inherits(copy, "zuspark_connection")) {
    copy$transport <- fake
  } else {
    copy$con$transport <- fake
  }
  copy
}

# The methods a log file of local_fake_spark() holds.
fake_log_methods <- function(log_file) {
  if (!file.exists(log_file)) character() else readLines(log_file)
}

fake_answer <- function(method, request, rows) {
  head <- list(
    session_id = request$session_id,
    server_side_session_id = fake_server_side_session_id
  )
  switch(
    method,
    Config = encode_response(head, "Config"),
    AnalyzePlan = {
      body <- if (!is.null(request$schema)) {
        list(
          schema = list(
            schema = fake_struct(rows(fake_relation_sql(
              request$schema$plan$root
            )))
          )
        )
      } else {
        list(spark_version = list(version = "4.2.1"))
      }
      encode_response(c(head, body), "AnalyzePlan")
    },
    ReleaseSession = encode_response(head, "ReleaseSession"),
    ReleaseExecute = encode_response(
      c(head, list(operation_id = request$operation_id)),
      "ReleaseExecute"
    ),
    Interrupt = encode_response(
      c(head, list(interrupted_ids = request$operation_id %||% character())),
      "Interrupt"
    ),
    ExecutePlan = fake_execution(request, rows, head),
    stop(replay_mismatch(
      sprintf("The fake has no answer for %s.", method),
      method
    ))
  )
}

fake_execution <- function(request, rows, head) {
  head$operation_id <- request$operation_id
  message <- function(body) {
    encode_response(
      c(head, list(response_id = zuspark_uuid()), body),
      "ExecutePlan"
    )
  }
  done <- message(list(result_complete = setNames(list(), character())))
  command <- request$plan$command$sql_command
  if (!is.null(command)) {
    sql <- command$input$sql$query %||% command$sql
    relation <- if (fake_is_query(sql)) {
      list(sql = list(query = sql))
    } else {
      list(local_relation = setNames(list(), character()))
    }
    return(list(
      message(list(sql_command_result = list(relation = relation))),
      done
    ))
  }
  df <- rows(fake_relation_sql(request$plan$root))
  batch <- list(
    row_count = nrow(df),
    data = zuarrow::arrow_write(df, format = "stream"),
    start_offset = 0
  )
  list(message(list(arrow_batch = batch)), done)
}

fake_is_query <- function(sql) {
  grepl(
    "^\\s*(\\(|(SELECT|WITH|VALUES|FROM|TABLE)\\b)",
    sql,
    ignore.case = TRUE,
    perl = TRUE
  )
}

fake_relation_sql <- function(relation) relation$sql$query %||% ""

# A data frame's columns as Spark's DataType struct.
fake_struct <- function(df) {
  type <- function(x) {
    if (is.integer(x)) {
      list(integer = setNames(list(), character()))
    } else if (is.double(x)) {
      list(double = setNames(list(), character()))
    } else if (is.logical(x)) {
      list(boolean = setNames(list(), character()))
    } else {
      list(string = setNames(list(), character()))
    }
  }
  fields <- Map(
    function(name, x) list(name = name, data_type = type(x), nullable = TRUE),
    names(df),
    df
  )
  list(struct = list(fields = unname(fields)))
}
