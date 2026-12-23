# Who owns a connection (design §7.2): a forked child, a copy unserialised
# in the same session, the finaliser of a dropped connection, and a
# connect cut short. Run on the fake server of helper-fake-spark.R, which
# answers in any order, and asserted on what it received.

test_that("a forked child never releases the parent's session (#138, #112)", {
  skip_if(
    .Platform$OS.type == "windows",
    "parallel::mcparallel() needs fork(), which Windows does not have"
  )
  log_file <- withr::local_tempfile()
  local_fake_spark(log_file = log_file)
  con <- fake_connect()
  ids <- spark_session_id(con)
  here <- environment()
  # What the child returns, and the calls the fake received from it.
  in_child <- function(expr) {
    before <- length(fake_log_methods(log_file))
    job <- parallel::mcparallel(expr, silent = TRUE)
    value <- parallel::mccollect(job, wait = TRUE)[[1L]]
    list(value = value, methods = fake_log_methods(log_file)[-seq_len(before)])
  }

  # The child may use the connection.
  used <- in_child(nrow(spark_collect(spark_sql(con, "SELECT 1 AS a"))))
  expect_identical(used$value, 1L)
  expect_contains(used$methods, "ExecutePlan")
  expect_false("ReleaseSession" %in% used$methods)

  # A child that drops it and collects it releases nothing.
  dropped <- in_child({
    rm("con", envir = here)
    invisible(gc())
    invisible(gc())
    "collected"
  })
  expect_identical(dropped$value, "collected")
  expect_identical(dropped$methods, character())

  # A child that disconnects closes its own view only.
  disconnected <- in_child({
    value <- spark_disconnect(con)
    after <- tryCatch(spark_sql(con, "SELECT 1 AS a"), error = function(e) {
      class(e)
    })
    list(value = value, after = after)
  })
  expect_true(disconnected$value$value)
  expect_contains(disconnected$value$after, "zuspark_session_error")
  expect_identical(disconnected$methods, character())

  # The parent's connection is the same session, and still works.
  expect_identical(spark_session_id(con), ids)
  expect_identical(
    spark_collect(spark_sql(con, "SELECT 1 AS a")),
    data.frame(a = 1L)
  )
  expect_true(spark_disconnect(con))
  expect_identical(sum(fake_log_methods(log_file) == "ReleaseSession"), 1L)
})

test_that("copies of a connection in one session share its released state (#141)", {
  fake <- local_fake_spark()
  con <- fake_connect()
  copy <- same_session_copy(con)
  expect_match(capture.output(print(copy))[[1L]], "(Spark 4.2.1)", fixed = TRUE)
  expect_true(spark_disconnect(con))
  # The copy is released too: it says so, refuses every verb, and a second
  # disconnect through it releases nothing.
  expect_match(capture.output(print(copy))[[1L]], "(released)", fixed = TRUE)
  expect_error(
    spark_sql(copy, "SELECT 1 AS a"),
    class = "zuspark_session_error"
  )
  expect_error(spark_config(copy), class = "zuspark_session_error")
  expect_false(spark_disconnect(copy))
  expect_identical(sum(fake$methods == "ReleaseSession"), 1L)
})

test_that("a copy in use keeps the session after the original is collected, until it goes too (#141)", {
  fake <- local_fake_spark()
  con <- fake_connect()
  key <- con$channel_key
  q <- spark_sql(con, "SELECT 1 AS a")
  q2 <- same_session_copy(q)
  expect_identical(spark_collect(q2), data.frame(a = 1L))

  rm(con, q)
  invisible(gc())
  expect_false("ReleaseSession" %in% fake$methods)
  expect_identical(spark_collect(q2), data.frame(a = 1L))

  # The last copy goes: its session is released once, and the channel
  # closed.
  rm(q2)
  invisible(gc())
  expect_identical(sum(fake$methods == "ReleaseSession"), 1L)
  expect_false(exists(key, envir = channels, inherits = FALSE))
})

test_that("a copy not used before the original is collected finds the session released (#141)", {
  # R runs no code when unserialize() makes a copy, so a copy is known
  # only from its first use (design §7.2).
  fake <- local_fake_spark()
  con <- fake_connect()
  q2 <- same_session_copy(spark_sql(con, "SELECT 1 AS a"))
  rm(con)
  invisible(gc())
  expect_identical(sum(fake$methods == "ReleaseSession"), 1L)
  expect_error(spark_collect(q2), class = "zuspark_session_error")
  expect_identical(sum(fake$methods == "ExecutePlan"), 1L)
})

test_that("a copy's query is interrupted through the connection it was copied from (#141)", {
  fake <- local_fake_spark()
  con <- fake_connect()
  q <- spark_sql(con, "SELECT 1 AS a")
  spark_collect(q)
  q2 <- same_session_copy(q)
  expect_no_error(spark_interrupt(con, q2))
  last <- fake$requests[[length(fake$requests)]]
  expect_identical(last$interrupt_type, "INTERRUPT_TYPE_OPERATION_ID")
  expect_identical(last$operation_id, q$operation_id)
  # A query of another connection is still refused.
  other <- fake_connect()
  expect_error(spark_interrupt(other, q2), class = "zuspark_error")
})

test_that("a dropped connection is released once, and its channel closed, when collected (#113)", {
  fake <- local_fake_spark()
  con <- fake_connect()
  key <- con$channel_key
  ch <- connection_channel(con)
  session <- con$session_id
  rm(con)
  invisible(gc())
  expect_identical(fake$methods, c("Config", "AnalyzePlan", "ReleaseSession"))
  expect_identical(fake$requests[[3L]]$session_id, session)
  expect_false(fake$requests[[3L]]$allow_reconnect %||% FALSE)
  expect_true(ch$closed)
  expect_false(exists(key, envir = channels, inherits = FALSE))
})

test_that("the finaliser raises nothing when the release fails, and still closes the channel (#113)", {
  fake <- local_fake_spark(
    hooks = list(
      ReleaseSession = function(request, default) {
        stop(grpc_status_condition("UNAVAILABLE", "connection refused"))
      }
    )
  )
  con <- fake_connect()
  key <- con$channel_key
  ch <- connection_channel(con)
  # gc() runs it where no handler of the caller's would see a condition,
  # so it is called here directly too.
  expect_no_condition(finalize_connection(con))
  expect_identical(fake$methods, c("Config", "AnalyzePlan", "ReleaseSession"))
  expect_true(ch$closed)
  expect_false(exists(key, envir = channels, inherits = FALSE))

  con <- fake_connect()
  key <- con$channel_key
  ch <- connection_channel(con)
  rm(con)
  invisible(gc())
  expect_identical(sum(fake$methods == "ReleaseSession"), 2L)
  expect_true(ch$closed)
  expect_false(exists(key, envir = channels, inherits = FALSE))
})

test_that("an interrupt while connecting closes the channel, and releases a session Config opened (#113)", {
  for (at in c("Config", "AnalyzePlan")) {
    before <- ls(channels)
    hooks <- stats::setNames(
      list(function(request, default) stop(r_interrupt())),
      at
    )
    fake <- local_fake_spark(hooks = hooks)
    got <- tryCatch(
      spark_connect("sc://fake.invalid"),
      interrupt = function(e) "interrupted"
    )
    expect_identical(got, "interrupted", label = at)
    expect_identical(setdiff(ls(channels), before), character(), label = at)
    # Config made the session only if it answered.
    expected <- if (at == "Config") {
      "Config"
    } else {
      c("Config", "AnalyzePlan", "ReleaseSession")
    }
    expect_identical(fake$methods, expected, label = at)
  }

  # An interrupt during that release ends the release only: the connect's
  # own error is the one raised.
  before <- ls(channels)
  fake <- local_fake_spark(
    hooks = list(
      AnalyzePlan = function(request, default) {
        stop(grpc_status_condition("UNAVAILABLE", "connection reset"))
      },
      ReleaseSession = function(request, default) stop(r_interrupt())
    )
  )
  err <- tryCatch(
    spark_connect("sc://fake.invalid"),
    error = identity,
    interrupt = identity
  )
  expect_s3_class(err, "zugrpc_error_unavailable")
  expect_identical(fake$methods, c("Config", "AnalyzePlan", "ReleaseSession"))
  expect_identical(setdiff(ls(channels), before), character())
})
