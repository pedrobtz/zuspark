# Reattachable execution and result checks (design §7.4, §7.5).

test_that("a result the server cut is reattached, every row once", {
  calls <- local_replay("reattach")
  con <- replay_connect("reattach")
  spark_config(con, spark.sql.execution.arrow.maxRecordsPerBatch = 100)
  q <- spark_sql(con, reattach_sql)
  df <- spark_collect(q)
  expect_identical(df$id, as.numeric(0:999))
  expect_gte(q$reattaches, 2L)
  spark_disconnect(con)
  expect_identical(sum(calls$methods == "ReattachExecute"), q$reattaches)
})

test_that("reattach resumes after the last consumed response", {
  calls <- local_replay("reattach")
  con <- replay_connect("reattach")
  spark_config(con, spark.sql.execution.arrow.maxRecordsPerBatch = 100)
  spark_collect(spark_sql(con, reattach_sql))
  spark_disconnect(con)
  methods <- calls$methods
  for (n in which(methods == "ReattachExecute")) {
    # The previous stream's last response, whatever call carried it.
    prev <- max(which(methods[seq_len(n - 1L)] %in% c("ExecutePlan", "ReattachExecute")))
    last <- decode_stream_fixture("reattach", prev)
    expect_identical(
      calls$requests[[n]]$last_response_id,
      last[[length(last)]]$response_id,
      label = sprintf("call %d", n)
    )
  }
})

test_that("consumed responses are released along the way and at the end", {
  calls <- local_replay("reattach")
  con <- replay_connect("reattach")
  spark_config(con, spark.sql.execution.arrow.maxRecordsPerBatch = 100)
  spark_collect(spark_sql(con, reattach_sql))
  spark_disconnect(con)
  releases <- calls$requests[calls$methods == "ReleaseExecute"]
  until <- Filter(function(r) !is.null(r$release_until), releases)
  expect_gte(length(until), 1L)
  expect_false(is.null(releases[[length(releases)]]$release_all))
})

test_that("each inline release names the last response consumed before it", {
  calls <- local_replay("reattach")
  con <- replay_connect("reattach")
  spark_config(con, spark.sql.execution.arrow.maxRecordsPerBatch = 100)
  spark_collect(spark_sql(con, reattach_sql))
  spark_disconnect(con)

  # The rule, replayed over the recorded responses: per operation, a
  # release after every `release_every` responses, naming the last one
  # consumed, until the result is complete.
  expected <- character()
  unreleased <- 0L
  complete <- FALSE
  for (n in seq_along(calls$methods)) {
    method <- calls$methods[[n]]
    if (method == "ExecutePlan") {
      unreleased <- 0L
      complete <- FALSE
    }
    if (!method %in% c("ExecutePlan", "ReattachExecute")) next
    for (r in decode_stream_fixture("reattach", n)) {
      if (!is.null(r$result_complete)) complete <- TRUE
      unreleased <- unreleased + 1L
      if (!complete && unreleased >= release_every) {
        expected <- c(expected, r$response_id)
        unreleased <- 0L
      }
    }
  }
  releases <- calls$requests[calls$methods == "ReleaseExecute"]
  sent <- unlist(lapply(releases, function(r) r$release_until$response_id))
  expect_gte(length(expected), 1L)
  expect_identical(sent, expected)
})

test_that("a stream that fails before any response is re-sent only when the operation never arrived", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  recorded <- read_stream_fixture("sql-query", fixture_calls("sql-query")$stem[[5]])
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  sent <- character()
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    sent <<- c(sent, method)
    switch(method,
      ExecutePlan = if (sum(sent == "ExecutePlan") == 1L) {
        replay_stream(list(grpc_transport_condition()))
      } else {
        replay_stream(recorded)
      },
      ReattachExecute = replay_stream(list(grpc_status_condition(
        "INTERNAL", "[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle is invalid."
      ))),
      ReleaseExecute = release
    )
  }
  expect_identical(nrow(spark_collect(q)), 5L)
  expect_identical(sent, c("ExecutePlan", "ReattachExecute", "ExecutePlan", "ReleaseExecute"))
  close_connection(con)
})

test_that("other reattach failures are not retried", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    switch(method,
      ExecutePlan = replay_stream(list(grpc_transport_condition())),
      ReattachExecute = replay_stream(list(grpc_status_condition("UNAVAILABLE", "gone"))),
      ReleaseExecute = release
    )
  }
  expect_error(spark_collect(q), class = "zugrpc_error_unavailable")
  close_connection(con)
})

test_that("a start_offset that is not the running total is a protocol error", {
  local_replay("sql-query", responses = list(`5` = function(messages) {
    i <- which_response(messages, "arrow_batch")
    edit_response(messages, i, function(x) {
      x$arrow_batch$start_offset <- 3
      x
    })
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_error(spark_collect(q), "starts at row 3", class = "zuspark_protocol_error")
})

test_that("a row_count that disagrees with the batches is a protocol error", {
  local_replay("sql-query", responses = list(`5` = function(messages) {
    # The last batch, so that no later start_offset notices first.
    i <- max(which(vapply(seq_along(messages), function(j) {
      !is.null(zuproto::proto_decode(messages[[j]], "spark.connect.ExecutePlanResponse", spark_pool())$arrow_batch)
    }, logical(1))))
    edit_response(messages, i, function(x) {
      x$arrow_batch$row_count <- x$arrow_batch$row_count + 1
      x
    })
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_error(spark_collect(q), "counted", class = "zuspark_protocol_error")
})

test_that("malformed Arrow data is a protocol error", {
  local_replay("sql-query", responses = list(`5` = function(messages) {
    i <- which_response(messages, "arrow_batch")
    edit_response(messages, i, function(x) {
      x$arrow_batch$data <- x$arrow_batch$data[seq_len(20)]
      x
    })
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_error(spark_collect(q), class = "zuspark_protocol_error")
})

test_that("a response that does not decode is a protocol error", {
  local_replay("sql-query", responses = list(`5` = function(messages) {
    messages[[1]] <- as.raw(c(0xff, 0xff, 0xff))
    messages
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_error(spark_collect(q), "does not decode", class = "zuspark_protocol_error")
})

test_that("a response of an unknown type is skipped and counted", {
  local_replay("sql-query", responses = list(`5` = function(messages) {
    i <- which_response(messages, "result_complete")
    extra <- zuproto::proto_decode(messages[[i]], "spark.connect.ExecutePlanResponse", spark_pool())
    extra$result_complete <- NULL
    extra$checkpoint_command_result <- list()
    # Its own id: a response id is consumed once (#152).
    extra$response_id <- "unknown-type"
    append(messages, list(encode_response(extra, "ExecutePlan")), after = i - 1L)
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_identical(nrow(spark_collect(q)), 5L)
  expect_identical(q$skipped, 1L)
})

test_that("an abandoned execution releases everything", {
  calls <- local_replay("sql-query", responses = list(`5` = function(messages) {
    messages[[2]] <- as.raw(c(0xff, 0xff, 0xff))
    messages
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_error(spark_collect(q), class = "zuspark_protocol_error")
  expect_identical(calls$methods[[6]], "ReleaseExecute")
  expect_false(is.null(calls$requests[[6]]$release_all))
})

test_that("a stream that never progresses is a protocol error", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  first <- read_stream_fixture("sql-query", fixture_calls("sql-query")$stem[[5]])[1]
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    switch(method,
      ExecutePlan = replay_stream(first),
      # Cut, not ended cleanly: a clean, empty stream is reattached
      # without limit (#149).
      ReattachExecute = replay_stream(list(grpc_transport_condition())),
      ReleaseExecute = release
    )
  }
  expect_error(spark_collect(q), "no progress", class = "zuspark_protocol_error")
  close_connection(con)
})

test_that("a failed release after ResultComplete keeps the result", {
  # Calls 4 and 6 are the releases after the SqlCommand's and the query's
  # ResultComplete. Both fail; the statement ran, so neither is an error.
  fail <- function(bytes) stop(grpc_transport_condition())
  calls <- local_replay("sql-query", responses = list("4" = fail, "6" = fail))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_s3_class(q, "zuspark_query")
  df <- spark_collect(q)
  expect_identical(nrow(df), 5L)
  expect_identical(calls$methods[c(4, 6)], c("ReleaseExecute", "ReleaseExecute"))
  close_connection(con)
})

test_that("a response for another operation, or a result without its parts, is a protocol error", {
  sql <- "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)"
  without <- function(member) {
    function(messages) {
      keep <- vapply(messages, function(m) {
        is.null(zuproto::proto_decode(m, "spark.connect.ExecutePlanResponse", spark_pool())[[member]])
      }, logical(1))
      messages[keep]
    }
  }

  # A response on the query's stream (call 5) for another operation.
  local_replay("sql-query", responses = list(`5` = function(messages) {
    edit_response(messages, 1L, function(x) {
      x$operation_id <- "00000000-0000-4000-8000-000000000000"
      x
    })
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, sql)
  expect_error(spark_collect(q), class = "zuspark_protocol_error")
  close_connection(con)

  # The SqlCommand (call 3) answered without its SqlCommandResult.
  local_replay("sql-query", responses = list(`3` = without("sql_command_result")))
  con <- replay_connect("sql-query")
  expect_error(spark_sql(con, sql), class = "zuspark_protocol_error")
  close_connection(con)

  # The query (call 5) finished without a single batch.
  local_replay("sql-query", responses = list(`5` = without("arrow_batch")))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, sql)
  expect_error(spark_collect(q), class = "zuspark_protocol_error")
  close_connection(con)
})

test_that("a reattach after a stream that failed before any response keeps its first response", {
  # ExecutePlan fails before any response; the operation did arrive, so the
  # reattach answers with the whole result. Its first response is read to
  # decide whether the operation exists, and must still be consumed.
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  recorded <- read_stream_fixture("sql-query", fixture_calls("sql-query")$stem[[5]])
  # The reattach answers from the first batch on, so that losing its first
  # response would lose rows.
  is_batch <- vapply(decode_stream_fixture("sql-query", 5), function(r) !is.null(r$arrow_batch), logical(1))
  from_batch <- recorded[seq(which(is_batch)[[1L]], length(recorded))]
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  sent <- character()
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    sent <<- c(sent, method)
    switch(method,
      ExecutePlan = replay_stream(list(grpc_transport_condition())),
      ReattachExecute = replay_stream(from_batch),
      ReleaseExecute = release
    )
  }
  df <- spark_collect(q)
  expect_identical(df$id, as.numeric(0:4))
  expect_identical(q$rows, 5)
  expect_identical(sent, c("ExecutePlan", "ReattachExecute", "ReleaseExecute"))
  close_connection(con)
})

test_that("a failed inline release keeps the query's rows", {
  # Inline releases are calls 12 (and the release_until ones) of `reattach`.
  fail <- function(bytes) stop(grpc_transport_condition())
  releases <- which(fixture_calls("reattach")$method == "ReleaseExecute")
  until <- Filter(function(n) !is.null(decode_fixture("reattach", n, "request")$release_until), releases)
  local_replay("reattach", responses = stats::setNames(rep(list(fail), length(until)), until))
  con <- replay_connect("reattach")
  spark_config(con, spark.sql.execution.arrow.maxRecordsPerBatch = 100)
  df <- spark_collect(spark_sql(con, reattach_sql))
  expect_identical(df$id, as.numeric(0:999))
  close_connection(con)
})

test_that("an abandoned read cancels its stream", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  recorded <- read_stream_fixture("sql-query", fixture_calls("sql-query")$stem[[5]])
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  cancelled <- 0L
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    if (method == "ReleaseExecute") return(release)
    s <- replay_stream(edit_response(recorded, 1L, function(x) {
      x$operation_id <- "00000000-0000-4000-8000-000000000000"
      x
    }))
    s$cancel <- function() cancelled <<- cancelled + 1L
    s
  }
  expect_error(spark_collect(q), class = "zuspark_protocol_error")
  expect_identical(cancelled, 1L)
  close_connection(con)
})

test_that("OPERATION_NOT_FOUND is read from the error class, the message only without one", {
  status <- spark_status_condition(error_class = "INVALID_HANDLE.OPERATION_NOT_FOUND", message = "gone")
  expect_true(operation_not_found(as_zuspark_error(status)))
  other <- spark_status_condition(error_class = "INVALID_HANDLE.SESSION_CLOSED", message = "OPERATION_NOT_FOUND mentioned")
  expect_false(operation_not_found(as_zuspark_error(other)))
  bare <- grpc_status_condition("INTERNAL", "[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle is invalid.")
  expect_true(operation_not_found(as_zuspark_error(bare)))
})

test_that("a transport error on a reattach's first read is a cut, and the read reattaches again", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  recorded <- read_stream_fixture("sql-query", fixture_calls("sql-query")$stem[[5]])
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  sent <- character()
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    sent <<- c(sent, method)
    switch(method,
      ExecutePlan = replay_stream(list(grpc_transport_condition())),
      ReattachExecute = if (sum(sent == "ReattachExecute") == 1L) {
        replay_stream(list(grpc_transport_condition()))
      } else {
        replay_stream(recorded)
      },
      ReleaseExecute = release
    )
  }
  expect_identical(nrow(spark_collect(q)), 5L)
  expect_identical(sent, c("ExecutePlan", "ReattachExecute", "ReattachExecute", "ReleaseExecute"))
  close_connection(con)
})

test_that("nothing after ResultComplete is read, and one release-all follows (#135)", {
  expected <- data.frame(id = as.numeric(0:4), twice = as.numeric(0:4 * 2), s = as.character(0:4))
  late_batch <- edit_response(query_messages(), which_response(query_messages(), "arrow_batch"), function(x) {
    x$arrow_batch$start_offset <- 5
    x$response_id <- "after-the-end"
    x
  })[[which_response(query_messages(), "arrow_batch")]]
  tails <- list(
    status = spark_status_condition(),
    transport = grpc_transport_condition(),
    r_interrupt = r_interrupt(),
    grpc_interrupt = grpc_interrupt(),
    batch = late_batch
  )
  for (name in names(tails)) {
    # The query's stream (spark_collect()).
    local_replay("sql-query")
    con <- replay_connect("sql-query")
    q <- spark_sql(con, query_sql())
    srv <- script_execution(con, list(c(query_messages(), tails[name])))
    df <- tryCatch(spark_collect(q), error = identity)
    expect_identical(df, expected, label = name)
    expect_identical(q$rows, 5, label = name)
    expect_identical(srv$methods, c("ExecutePlan", "ReleaseExecute"), label = name)
    expect_identical(sent_releases(srv), "all", label = name)
    expect_identical(srv$cancelled, 1L, label = name)
    close_connection(con)

    # The SqlCommand's stream (spark_sql()), call 3 of the recording.
    calls <- local_replay("sql-query", responses = list(`3` = function(messages) c(messages, tails[name])))
    con <- replay_connect("sql-query")
    q <- tryCatch(spark_sql(con, query_sql()), error = identity)
    expect_s3_class(q, "zuspark_query")
    expect_identical(calls$methods, c("Config", "AnalyzePlan", "ExecutePlan", "ReleaseExecute"), label = name)
    expect_false(is.null(calls$requests[[4]]$release_all), label = name)
    close_connection(con)
  }
})

test_that("a release that fails in any way but the session's keeps the result (#134)", {
  answers <- list(
    unavailable = function(bytes) stop(grpc_status_condition("UNAVAILABLE", "gone")),
    spark = function(bytes) {
      stop(spark_status_condition(
        error_class = "INVALID_HANDLE.OPERATION_NOT_FOUND",
        sql_state = "HY000",
        message = "[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle is invalid.",
        parameters = "{\"handle\":\"x\"}"
      ))
    },
    undecodable = function(bytes) as.raw(c(0xff, 0xff, 0xff)),
    session = function(bytes) {
      x <- zuproto::proto_decode(bytes, "spark.connect.ReleaseExecuteResponse", spark_pool())
      x$server_side_session_id <- "00000000-0000-4000-8000-000000000000"
      zuproto::proto_encode(x, "spark.connect.ReleaseExecuteResponse", spark_pool())
    }
  )
  # The inline release of 20 batches comes after the 16th response.
  twenty <- batch_copies(20)
  sixteenth <- zuproto::proto_decode(twenty[[16]], "spark.connect.ExecutePlanResponse", spark_pool())$response_id
  for (name in names(answers)) {
    answer <- answers[[name]]
    kept <- name != "session"
    outcome <- function(expr) {
      x <- tryCatch(expr, error = identity)
      if (kept) x else inherits(x, "zuspark_session_error")
    }

    # A command's release (call 4 of sql-command): the statement ran.
    local_replay("sql-command", responses = list(`4` = answer))
    con <- replay_connect("sql-command")
    expect_identical(
      outcome(spark_sql(con, "SHOW DATABASES")),
      if (kept) data.frame(namespace = "default") else TRUE,
      label = paste(name, "command")
    )
    close_connection(con)

    # A query's release after ResultComplete (call 6 of sql-query).
    local_replay("sql-query", responses = list(`6` = answer))
    con <- replay_connect("sql-query")
    q <- spark_sql(con, query_sql())
    df <- outcome(spark_collect(q))
    expect_identical(if (kept) nrow(df) else df, if (kept) 5L else TRUE, label = paste(name, "final"))
    close_connection(con)

    # The inline release, then the release-all at the end.
    local_replay("sql-query")
    con <- replay_connect("sql-query")
    q <- spark_sql(con, query_sql())
    srv <- script_execution(con, list(twenty), releases = list(answer))
    df <- outcome(spark_collect(q))
    expect_identical(if (kept) nrow(df) else df, if (kept) 20L else TRUE, label = paste(name, "inline"))
    expect_identical(sent_releases(srv), c(paste("until", sixteenth), "all"), label = paste(name, "inline"))
    close_connection(con)
  }
})

test_that("the inline release straddles 16 and 32 responses (#115)", {
  # One release_until after every 16th response, naming it, and none for
  # ResultComplete as the 16th or 32nd; then one release-all.
  for (k in c(15L, 16L, 17L, 31L, 32L, 33L)) {
    result <- complete_after(k)
    local_replay("sql-query")
    con <- replay_connect("sql-query")
    q <- spark_sql(con, query_sql())
    srv <- script_execution(con, list(result$messages))
    df <- spark_collect(q)
    expect_identical(nrow(df), k, label = sprintf("%d responses", k))
    at <- release_every * seq_len(k %/% release_every)
    expect_identical(
      sent_releases(srv),
      c(sprintf("until %s", result$ids[at]), "all"),
      label = sprintf("%d responses", k)
    )
    close_connection(con)
  }

  # The count runs on across a reattach: 10 responses, a cut, then 7.
  result <- complete_after(17L)
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  srv <- script_execution(con, list(
    c(result$messages[1:10], list(grpc_transport_condition())),
    result$messages[-(1:10)]
  ))
  expect_identical(nrow(spark_collect(q)), 17L)
  expect_identical(srv$methods, c("ExecutePlan", "ReattachExecute", "ReleaseExecute", "ReleaseExecute"))
  expect_identical(srv$requests[[2]]$last_response_id, result$ids[[10]])
  expect_identical(sent_releases(srv), c(paste("until", result$ids[[16]]), "all"))
  close_connection(con)
})

test_that("three reattaches cut before a new response end the execution, counted from the first reattach (#136, #116)", {
  recorded <- query_messages()
  cut <- list(grpc_transport_condition())
  # The first stream is cut before any response, or after three; then `n`
  # reattaches are cut before a new response, then one brings the rest.
  starts <- list(
    before = list(first = cut, rest = recorded),
    after = list(first = c(recorded[1:3], cut), rest = recorded[-(1:3)])
  )
  for (start in names(starts)) {
    for (n in 2:4) {
      label <- sprintf("%d stalls %s the first response", n, start)
      local_replay("sql-query")
      con <- replay_connect("sql-query")
      q <- spark_sql(con, query_sql())
      srv <- script_execution(con, c(list(starts[[start]]$first), rep(list(cut), n), list(starts[[start]]$rest)))
      df <- tryCatch(spark_collect(q), error = identity)
      if (n < 3L) {
        expect_identical(nrow(df), 5L, label = label)
        expect_identical(srv$methods, c("ExecutePlan", rep("ReattachExecute", n + 1L), "ReleaseExecute"), label = label)
      } else {
        expect_s3_class(df, "zuspark_protocol_error")
        expect_identical(srv$methods, c("ExecutePlan", rep("ReattachExecute", 3L), "ReleaseExecute"), label = label)
      }
      expect_identical(sent_releases(srv), "all", label = label)
      close_connection(con)
    }
  }

  # Progress ends a row: two stalls, a stream with new responses, two more.
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  srv <- script_execution(con, list(c(recorded[1:3], cut), cut, cut, c(recorded[4:6], cut), cut, cut, recorded[-(1:6)]))
  expect_identical(spark_collect(q)$id, as.numeric(0:4))
  expect_identical(sum(srv$methods == "ReattachExecute"), 6L)
  close_connection(con)

  # A re-sent ExecutePlan, after OPERATION_NOT_FOUND, is a reattach too.
  not_found <- list(grpc_status_condition("INTERNAL", "[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle is invalid."))
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  srv <- script_execution(con, c(list(cut), rep(list(not_found, cut), 4L)))
  expect_error(spark_collect(q), class = "zuspark_protocol_error")
  expect_identical(srv$methods, c("ExecutePlan", rep(c("ReattachExecute", "ExecutePlan"), 3L), "ReleaseExecute"))
  close_connection(con)
})

test_that("a stream that ends cleanly with nothing new is reattached, however often (#149)", {
  recorded <- query_messages()
  cut <- list(grpc_transport_condition())
  clean <- list()
  cases <- list(
    # Five clean, empty reattaches, before the first response and after.
    before = list(clean, clean, clean, clean, clean, clean, recorded),
    after = list(recorded[1:3], clean, clean, clean, clean, clean, recorded[-(1:3)]),
    # A clean end breaks a row of cuts.
    mixed = list(c(recorded[1:3], cut), cut, cut, clean, cut, cut, recorded[-(1:3)])
  )
  for (name in names(cases)) {
    local_replay("sql-query")
    con <- replay_connect("sql-query")
    q <- spark_sql(con, query_sql())
    srv <- script_execution(con, cases[[name]])
    df <- tryCatch(spark_collect(q), error = identity)
    expect_identical(df$id, as.numeric(0:4), label = name)
    expect_identical(q$reattaches, 6L, label = name)
    expect_identical(srv$methods, c("ExecutePlan", rep("ReattachExecute", 6L), "ReleaseExecute"), label = name)
    close_connection(con)
  }
})

test_that("a response sent again after a reattach is skipped, with start_offset or without (#152)", {
  cut <- list(grpc_transport_condition())
  for (offsets in c(TRUE, FALSE)) {
    recorded <- if (offsets) query_messages() else without_offsets(query_messages())
    first <- which_response(recorded, "arrow_batch")
    first_id <- query_responses()[[first]]$response_id
    rest <- recorded[-seq_len(first)]
    repeats <- list(
      # The last response consumed, then the rest.
      last = recorded[first:length(recorded)],
      # Every response consumed, again, then the rest.
      all = recorded
    )
    for (name in names(repeats)) {
      label <- sprintf("%s again, %s start_offset", name, if (offsets) "with" else "without")
      local_replay("sql-query")
      con <- replay_connect("sql-query")
      q <- spark_sql(con, query_sql())
      srv <- script_execution(con, list(c(recorded[seq_len(first)], cut), repeats[[name]]))
      df <- tryCatch(spark_collect(q), error = identity)
      expect_identical(df$id, as.numeric(0:4), label = label)
      expect_identical(q$rows, 5, label = label)
      expect_identical(srv$requests[[2]]$last_response_id, first_id, label = label)
      close_connection(con)
    }

    # A reattach that brings only what was consumed is no progress.
    label <- sprintf("only repeats, %s start_offset", if (offsets) "with" else "without")
    local_replay("sql-query")
    con <- replay_connect("sql-query")
    q <- spark_sql(con, query_sql())
    again <- c(recorded[first], cut)
    srv <- script_execution(con, list(c(recorded[seq_len(first)], cut), again, again, again, rest))
    expect_error(spark_collect(q), "no progress", class = "zuspark_protocol_error")
    reattaches <- srv$requests[srv$methods == "ReattachExecute"]
    expect_identical(length(reattaches), 3L, label = label)
    for (r in reattaches) expect_identical(r$last_response_id, first_id, label = label)
    close_connection(con)
  }
})

test_that("a stream takes no deadline, and execute_plan() returns only what its callers read (#157)", {
  recorded <- query_messages()
  local_replay("sql-query")
  con <- replay_connect("sql-query", deadline = 7)
  q <- spark_sql(con, query_sql())
  srv <- script_execution(con, list(c(recorded[1:3], list(grpc_transport_condition())), recorded[4:length(recorded)]))
  run <- execute_plan(con, list(root = q$relation))
  expect_identical(srv$methods, c("ExecutePlan", "ReattachExecute", "ReleaseExecute"))
  # A stream's deadline would cover the whole result (design §7.9).
  expect_identical(srv$deadlines, list(NULL, NULL, 5))
  expect_named(run, c("reattaches", "skipped", "metrics", "observed_metrics"))
  expect_identical(run$reattaches, 1L)
  expect_false(is.null(run$metrics))
  close_connection(con)
})
