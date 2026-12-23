# Interrupts (design §7.9).

test_that("an R interrupt during a stream cancels it and interrupts the operation", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  first <- read_stream_fixture("sql-query", fixture_calls("sql-query")$stem[[5]])[1]
  sent <- list()
  cancelled <- FALSE
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    sent[[length(sent) + 1L]] <<- list(method = method, request = zuproto::proto_decode(bytes, request_types[[method]], spark_pool(), enums = "character"))
    switch(method,
      ExecutePlan = {
        s <- replay_stream(c(first, list(structure(class = c("interrupt", "condition"), list(message = "", call = NULL)))))
        s$cancel <- function() cancelled <<- TRUE
        s
      },
      Interrupt = interrupt_response(con, sent[[1]]$request$operation_id),
      ReleaseExecute = release
    )
  }
  err <- tryCatch(spark_collect(q), error = identity)
  expect_s3_class(err, c("zuspark_interrupt_error", "zuspark_error"))
  op <- sent[[1]]$request$operation_id
  expect_identical(err$interrupted_ids, op)
  expect_identical(q$operation_id, op)
  expect_true(cancelled)
  methods <- vapply(sent, `[[`, "", "method")
  expect_identical(methods, c("ExecutePlan", "Interrupt", "ReleaseExecute"))
  expect_identical(sent[[2]]$request$interrupt_type, "INTERRUPT_TYPE_OPERATION_ID")
  expect_identical(sent[[2]]$request$operation_id, op)
  close_connection(con)
})

test_that("zugrpc's own interrupt condition takes the same path", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    switch(method,
      ExecutePlan = replay_stream(list(structure(
        class = c("zugrpc_error_interrupt", "zugrpc_error", "error", "condition"),
        list(message = "interrupted", call = NULL)
      ))),
      Interrupt = interrupt_response(con, character()),
      ReleaseExecute = release
    )
  }
  err <- tryCatch(spark_collect(q), error = identity)
  expect_s3_class(err, "zuspark_interrupt_error")
  expect_identical(err$interrupted_ids, character())
  expect_match(conditionMessage(err), "no operation")
  close_connection(con)
})

test_that("spark_interrupt() interrupts everything, one id, or a query's last run", {
  local_replay("connect")
  con <- replay_connect("connect")
  sent <- list()
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    req <- zuproto::proto_decode(bytes, "spark.connect.InterruptRequest", spark_pool(), enums = "character")
    sent[[length(sent) + 1L]] <<- req
    interrupt_response(con, if (nzchar(req$operation_id %||% "")) req$operation_id else c("a", "b"))
  }
  expect_identical(spark_interrupt(con), c("a", "b"))
  expect_identical(sent[[1]]$interrupt_type, "INTERRUPT_TYPE_ALL")
  expect_identical(spark_interrupt(con, "op-1"), "op-1")
  expect_identical(sent[[2]]$interrupt_type, "INTERRUPT_TYPE_OPERATION_ID")
  q <- new_query(con, "SELECT 1", list())
  expect_identical(spark_interrupt(con, q), character())
  q$operation_id <- "op-2"
  expect_identical(spark_interrupt(con, q), "op-2")
  expect_error(spark_interrupt(con, 1), class = "zuspark_error")
  close_connection(con)
})

test_that("an interrupt during a unary call is a zuspark_interrupt_error", {
  local_replay("schema")
  con <- replay_connect("schema")
  q <- spark_sql(con, schema_sql)
  sent <- character()
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    sent <<- c(sent, method)
    stop(structure(
      class = c("zugrpc_error_interrupt", "zugrpc_error", "error", "condition"),
      list(message = "interrupted", call = NULL)
    ))
  }
  err <- tryCatch(spark_schema(q), error = identity)
  expect_s3_class(err, "zuspark_interrupt_error")
  expect_s3_class(err, "zugrpc_error_interrupt")
  # A unary call is only cancelled: no Interrupt is sent.
  expect_identical(sent, "AnalyzePlan")
  close_connection(con)
})

test_that("a failed Interrupt call is told apart from a finished operation", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  release <- read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    switch(method,
      ExecutePlan = replay_stream(list(structure(
        class = c("zugrpc_error_interrupt", "zugrpc_error", "error", "condition"),
        list(message = "interrupted", call = NULL)
      ))),
      Interrupt = stop(grpc_transport_condition("connection reset")),
      ReleaseExecute = release
    )
  }
  err <- tryCatch(spark_collect(q), error = identity)
  expect_s3_class(err, "zuspark_interrupt_error")
  expect_match(conditionMessage(err), "could not be asked", fixed = TRUE)
  expect_s3_class(err$interrupt_failure, "zuspark_rpc_error")
  close_connection(con)
})

test_that("spark_interrupt() refuses a query of another connection", {
  # A second connection, with a session of its own. A copy of the first,
  # with its key, is the same connection (#141, test-lifecycle.R).
  fake <- local_fake_spark()
  con <- fake_connect()
  other <- fake_connect()
  q <- spark_sql(con, "SELECT 1 AS a")
  err <- condition_of(spark_interrupt(other, q))
  expect_s3_class(err, "zuspark_error")
  expect_false(inherits(err, "zuspark_session_error"))
  expect_false("Interrupt" %in% fake$methods)
})

test_that("an interrupt at any read of a running execution interrupts its operation (#137)", {
  recorded <- query_messages()
  cut <- list(grpc_transport_condition())
  not_found <- list(grpc_status_condition("INTERNAL", "[INVALID_HANDLE.OPERATION_NOT_FOUND] The handle is invalid."))
  for (kind in c("r", "grpc")) {
    intr <- if (kind == "r") r_interrupt() else grpc_interrupt()
    # Each site: the streams, the releases, and the calls before Interrupt.
    sites <- list(
      execute_open = list(list(intr), list(), "ExecutePlan"),
      execute_first_read = list(list(list(intr)), list(), "ExecutePlan"),
      execute_later_read = list(list(c(recorded[1:3], list(intr))), list(), "ExecutePlan"),
      reattach_open = list(list(c(recorded[1:3], cut), intr), list(), c("ExecutePlan", "ReattachExecute")),
      reattach_first_read = list(list(cut, list(intr)), list(), c("ExecutePlan", "ReattachExecute")),
      reattach_later_read = list(list(c(recorded[1:3], cut), c(recorded[4:5], list(intr))), list(), c("ExecutePlan", "ReattachExecute")),
      resent_execute_open = list(list(cut, not_found, intr), list(), c("ExecutePlan", "ReattachExecute", "ExecutePlan")),
      inline_release = list(list(batch_copies(20)), list(function(bytes) stop(intr)), c("ExecutePlan", "ReleaseExecute"))
    )
    for (site in names(sites)) {
      label <- paste(kind, site)
      local_replay("sql-query")
      con <- replay_connect("sql-query")
      q <- spark_sql(con, query_sql())
      srv <- script_execution(con, sites[[site]][[1]], releases = sites[[site]][[2]])
      err <- tryCatch(spark_collect(q), condition = identity)
      op <- srv$requests[[1]]$operation_id
      expect_s3_class(err, "zuspark_interrupt_error")
      expect_identical(err$operation_id, op, label = label)
      expect_identical(err$interrupted_ids, op, label = label)
      expect_identical(srv$methods, c(sites[[site]][[3]], "Interrupt", "ReleaseExecute"), label = label)
      interrupt <- c(srv$requests[srv$methods == "Interrupt"], list(list()))[[1L]]
      expect_identical(interrupt$interrupt_type, "INTERRUPT_TYPE_OPERATION_ID", label = label)
      expect_identical(interrupt$operation_id, op, label = label)
      expect_identical(utils::tail(sent_releases(srv), 1L), "all", label = label)
      close_connection(con)
    }
  }

  # After ResultComplete the statement has run: an interrupt during the
  # last release is raised, and nothing is interrupted.
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  srv <- script_execution(con, list(recorded), releases = list(function(bytes) stop(grpc_interrupt())))
  expect_error(spark_collect(q), class = "zuspark_interrupt_error")
  expect_identical(srv$methods, c("ExecutePlan", "ReleaseExecute"))
  close_connection(con)
})

test_that("after an interrupt, the Interrupt call and the release take a short deadline (#147)", {
  recorded <- query_messages()
  cut <- list(grpc_transport_condition())
  # An interrupt on the first stream, on a reattach, and during an inline
  # release; with the default deadline, and with one under 5 s.
  sites <- list(
    execute_read = list(list(c(recorded[1:3], list(r_interrupt()))), list()),
    reattach_read = list(list(c(recorded[1:3], cut), c(recorded[4:5], list(grpc_interrupt()))), list()),
    inline_release = list(list(batch_copies(20)), list(function(bytes) stop(r_interrupt())))
  )
  for (d in c(30, 2)) {
    for (site in names(sites)) {
      label <- sprintf("%s, deadline %s", site, d)
      local_replay("sql-query")
      con <- replay_connect("sql-query", deadline = d)
      q <- spark_sql(con, query_sql())
      srv <- script_execution(con, sites[[site]][[1]], releases = sites[[site]][[2]])
      expect_error(spark_collect(q), class = "zuspark_interrupt_error")
      after <- seq_along(srv$methods) >= match("Interrupt", srv$methods)
      expect_identical(srv$methods[after], c("Interrupt", "ReleaseExecute"), label = label)
      expect_identical(srv$deadlines[after], list(min(d, 5), min(d, 5)), label = label)
      close_connection(con)
    }
  }

  # spark_interrupt() is the user's own call, not a cleanup: it keeps the
  # connection's deadline.
  local_replay("connect")
  con <- replay_connect("connect", deadline = 30)
  seen <- NULL
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    seen <<- deadline
    interrupt_response(con, character())
  }
  spark_interrupt(con)
  expect_identical(seen, 30)
  close_connection(con)
})
