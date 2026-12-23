# Helpers for the connection tests in test-session.R and test-url.R, kept
# out of the test files so that devtools::test(shuffle = TRUE) cannot run
# a test before them.

# What zugrpc puts on each call: the channel's headers, then what its
# credentials provide.
sent_metadata <- function(ch) {
  if (is.null(ch$credentials)) {
    return(ch$headers)
  }
  c(ch$headers, zugrpc:::credentials_metadata(ch$credentials, "/m"))
}

# Connects through the `connect` replay and returns the connection and the
# zugrpc channel it made, both closed when the calling test ends.
connect_channel <- function(url, ..., env = parent.frame()) {
  local_replay("connect", env = env)
  con <- replay_connect("connect", url = url, ..., env = env)
  list(con = con, ch = connection_channel(con))
}

# The condition an expression raises, or NULL.
condition_of <- function(expr) {
  tryCatch({
    force(expr)
    NULL
  }, error = identity)
}

# Doubles from their IEEE 754 bits as hexadecimal, most significant byte
# first: exact, where reading decimal text back is not.
double_from_hex <- function(hex) {
  bytes <- lapply(hex, function(h) {
    rev(as.raw(strtoi(substring(h, seq(1, 15, 2), seq(2, 16, 2)), 16L)))
  })
  readBin(unlist(bytes), "double", n = length(hex), size = 8L, endian = "little")
}

# Spark 4.2.1's answer for a session it no longer holds, as its
# SparkConnectSessionManager raises it: SESSION_CHANGED after a restart,
# SESSION_CLOSED or SESSION_NOT_FOUND for a released or unknown id.
lost_session_condition <- function(error_class = "INVALID_HANDLE.SESSION_CHANGED", handle = "x") {
  spark_status_condition(
    error_class = error_class,
    sql_state = "HY000",
    message = sprintf("[%s] The handle %s is invalid.", error_class, handle),
    parameters = sprintf("{\"handle\":\"%s\"}", handle),
    error_id = NA
  )
}

# Each argument that takes `deadline`, as a function of it that connects
# through the fake server: spark_connect(), spark_connect_databricks(),
# and DBI's dbConnect() when DBI is installed (#120). Each returns the
# zuspark_connection.
deadline_routes <- function() {
  routes <- list(
    spark_connect = function(deadline) {
      spark_connect("sc://fake.invalid", user_id = "zuspark", deadline = deadline)
    },
    spark_connect_databricks = function(deadline) {
      spark_connect_databricks("dbc-1.cloud.databricks.com", "dapi-x", user_id = "zuspark", deadline = deadline)
    }
  )
  if (dbi_ready()) {
    routes$dbConnect <- function(deadline) {
      unwrap_con(DBI::dbConnect(spark_driver(), "sc://fake.invalid", user_id = "zuspark", deadline = deadline))
    }
  }
  routes
}

# The deadline each call of a fake server's log was given, by method: a
# list with one element per call, named by its method.
sent_deadlines <- function(log, from = 1L) {
  calls <- seq_along(log$methods)
  calls <- calls[calls >= from]
  stats::setNames(log$deadlines[calls], log$methods[calls])
}

# A fake server hook that reports Spark `version` (#118, #144).
version_hook <- function(version) {
  list(AnalyzePlan = function(request, default) {
    if (is.null(request$spark_version)) {
      return(default())
    }
    encode_response(list(
      session_id = request$session_id,
      server_side_session_id = fake_server_side_session_id,
      spark_version = list(version = version)
    ), "AnalyzePlan")
  })
}
