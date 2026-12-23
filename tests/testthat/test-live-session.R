# The session tests of test-session.R, against a live server (design §9).

test_that("live: connect, version and session ids", {
  con <- local_live_connection()
  expect_s3_class(con, "zuspark_connection")
  expect_identical(spark_version(con), "4.2.1")
  ids <- spark_session_id(con)
  expect_match(ids[["client"]], uuid_pattern)
  expect_match(ids[["server"]], uuid_pattern)
})

test_that("live: read, set, unset and restore settings", {
  con <- local_live_connection()
  all <- spark_config(con)
  expect_contains(names(all), "spark.app.name")

  zone <- spark_config(con, "spark.sql.session.timeZone")
  old <- spark_config(con, spark.sql.session.timeZone = "UTC", zuspark.test.key = "1")
  expect_identical(old, c(spark.sql.session.timeZone = zone[[1]], zuspark.test.key = NA))
  expect_identical(
    spark_config(con, "spark.sql.session.timeZone", "zuspark.test.key"),
    c(spark.sql.session.timeZone = "UTC", zuspark.test.key = "1")
  )
  do.call(spark_config, c(list(con), as.list(old)))
  expect_identical(
    spark_config(con, "spark.sql.session.timeZone", "zuspark.test.key"),
    c(spark.sql.session.timeZone = zone[[1]], zuspark.test.key = NA)
  )
})

test_that("live: a released session id is retired unless reconnects are allowed", {
  remote <- live_remote()
  con <- spark_connect(remote)
  withr::defer(if (!is_released(con)) spark_disconnect(con))
  id <- spark_session_id(con)[["client"]]
  expect_true(spark_disconnect(con))
  # Spark answers INTERNAL with INVALID_HANDLE.SESSION_CLOSED, a session
  # error with Spark's fields (#155).
  err <- tryCatch(spark_connect(remote, session_id = id), error = identity)
  expect_s3_class(err, "zuspark_session_error")
  expect_false(inherits(err, "zuspark_sql_error"))
  expect_identical(err$error_class, "INVALID_HANDLE.SESSION_CLOSED")

  con2 <- spark_connect(remote)
  withr::defer(if (!is_released(con2)) spark_disconnect(con2))
  id <- spark_session_id(con2)[["client"]]
  expect_true(spark_disconnect(con2, allow_reconnect = TRUE))
  again <- spark_connect(remote, session_id = id)
  withr::defer(if (!is_released(again)) spark_disconnect(again))
  expect_identical(spark_session_id(again)[["client"]], id)
  spark_disconnect(again)
})

test_that("live: a forked child that uses, drops or disconnects the connection leaves the parent's session open (#138, #112)", {
  skip_if(.Platform$OS.type == "windows", "parallel::mcparallel() needs fork(), which Windows does not have")
  # Not local_live_connection(): its deferred disconnect would hold the
  # connection, which the child must be able to collect.
  con <- spark_connect(live_remote())
  ids <- spark_session_id(con)
  here <- environment()
  in_child <- function(expr) {
    parallel::mccollect(parallel::mcparallel(expr, silent = TRUE), wait = TRUE)[[1L]]
  }
  expect_identical(in_child(spark_collect(spark_sql(con, "SELECT 41 + 1 AS x"))$x), 42L)
  expect_identical(
    in_child({
      rm("con", envir = here)
      invisible(gc())
      invisible(gc())
      "collected"
    }),
    "collected"
  )
  expect_true(in_child(spark_disconnect(con)))
  # The server still holds the parent's session, under the same ids.
  expect_identical(spark_collect(spark_sql(con, "SELECT 7 AS x"))$x, 7L)
  expect_identical(spark_session_id(con), ids)
  expect_true(spark_disconnect(con))
})

test_that("live: headers from the string reach the server without breaking calls", {
  con <- local_live_connection(`x-zuspark-test` = "1")
  expect_identical(spark_version(con), "4.2.1")
})

test_that("live: grpc_max_message_size bounds the responses zugrpc takes (#121)", {
  # One row holding a 2,000,000-character string arrives as one Arrow
  # batch of a little over 2 MB: refused under a 1 MB limit, read under a
  # 4 MB one. The limit set in the string is the one zugrpc applies.
  sql <- "SELECT repeat('x', 2000000) AS s"
  small <- local_live_connection(grpc_max_message_size = 1000000)
  err <- tryCatch(spark_collect(spark_sql(small, sql)), error = identity)
  expect_s3_class(err, "zuspark_rpc_error")
  expect_s3_class(err, "zugrpc_error_resource_exhausted")
  large <- local_live_connection(grpc_max_message_size = 4000000)
  expect_identical(nchar(spark_collect(spark_sql(large, sql))$s), 2000000L)
})

test_that("live: after a restart every call is a session error, and disconnect is TRUE (#155)", {
  # ZUSPARK_TEST_RESTART is a shell command that restarts the server in
  # ZUSPARK_TEST_REMOTE (live.yaml: docker restart spark). The test waits
  # for the server to answer again, so the tests after it are unaffected.
  restart <- Sys.getenv("ZUSPARK_TEST_RESTART")
  skip_if(!nzchar(restart), "ZUSPARK_TEST_RESTART is not set")
  remote <- live_remote()
  used <- spark_connect(remote)
  withr::defer(if (!is_released(used)) close_connection(used))
  untouched <- spark_connect(remote)
  withr::defer(if (!is_released(untouched)) close_connection(untouched))
  q <- spark_sql(used, "SELECT 1 AS x")
  err <- tryCatch(spark_sql(used, "SELECT * FROM zuspark_live_missing"), error = identity)
  expect_s3_class(err, "zuspark_sql_error")

  expect_identical(system(restart, ignore.stdout = TRUE), 0L)
  waited <- Sys.time() + 180
  repeat {
    probe <- tryCatch(spark_connect(remote, deadline = 5), error = identity)
    if (inherits(probe, "zuspark_connection") || Sys.time() > waited) {
      break
    }
    Sys.sleep(2)
  }
  expect_s3_class(probe, "zuspark_connection")
  spark_disconnect(probe)

  # Spark 4.2.1 answers INVALID_HANDLE.SESSION_CHANGED on every path.
  verbs <- list(
    sql = function() spark_sql(used, "SELECT 1"),
    collect = function() spark_collect(q),
    fetch = function() spark_fetch(q),
    execute = function() spark_execute(used, "SELECT 1"),
    schema = function() spark_schema(q),
    config = function() spark_config(used, "spark.app.name"),
    interrupt = function() spark_interrupt(used),
    details = function() spark_error_details(err)
  )
  for (verb in names(verbs)) {
    cnd <- tryCatch(verbs[[verb]](), error = identity)
    expect_s3_class(cnd, "zuspark_session_error")
    expect_false(inherits(cnd, "zuspark_sql_error"), label = verb)
  }
  # The server now holds a fresh session for `used`'s id, and none for
  # `untouched`'s: both are released.
  expect_true(spark_disconnect(used))
  expect_true(spark_disconnect(untouched))
})
