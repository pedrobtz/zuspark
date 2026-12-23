# SQL (design §7.3, §7.5), replayed from tests/testthat/fixtures/sql-*.

test_that("a query comes back unexecuted, then collects", {
  calls <- local_replay("sql-query", exhaust = TRUE)
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_s3_class(q, "zuspark_query")
  expect_null(q$rows)
  expect_identical(names(q$relation), "sql")

  df <- spark_collect(q)
  expect_identical(df, data.frame(id = as.numeric(0:4), twice = as.numeric(0:4 * 2), s = as.character(0:4)))
  expect_identical(q$rows, 5)
  expect_false(is.null(q$metrics))
  spark_disconnect(con)
  expect_identical(
    calls$methods,
    c("Config", "AnalyzePlan", "ExecutePlan", "ReleaseExecute", "ExecutePlan", "ReleaseExecute", "ReleaseSession")
  )
})

test_that("the SQL command carries both input and the deprecated sql (Q2)", {
  calls <- local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  cmd <- calls$requests[[3]]$plan$command$sql_command
  expect_identical(cmd$sql, q$sql)
  expect_identical(cmd$input$sql$query, q$sql)
  close_connection(con)
})

test_that("every execution is reattachable, with its own operation id", {
  calls <- local_replay("sql-query")
  con <- replay_connect("sql-query")
  spark_collect(spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)"))
  spark_disconnect(con)
  executes <- calls$requests[calls$methods == "ExecutePlan"]
  for (req in executes) {
    expect_true(req$request_options[[1]]$reattach_options$reattachable)
    expect_match(req$operation_id, uuid_pattern)
  }
  expect_false(identical(executes[[1]]$operation_id, executes[[2]]$operation_id))
  # The second execution runs the relation the first returned.
  expect_identical(executes[[2]]$plan$root, decode_stream_fixture("sql-query", 3)[[1]]$sql_command_result$relation)

  releases <- calls$requests[calls$methods == "ReleaseExecute"]
  expect_identical(
    vapply(releases, `[[`, "", "operation_id"),
    vapply(executes, `[[`, "", "operation_id")
  )
  for (req in releases) expect_false(is.null(req$release_all))
})

test_that("the requests have the recorded shape", {
  calls <- local_replay("sql-query")
  con <- replay_connect("sql-query")
  spark_collect(spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)"))
  spark_disconnect(con)
  for (n in seq_along(calls$requests)) {
    sent <- calls$requests[[n]]
    recorded <- decode_fixture("sql-query", n, "request")
    sent$client_type <- recorded$client_type <- NULL
    sent$operation_id <- recorded$operation_id <- NULL
    expect_identical(sent, recorded, label = sprintf("request %d", n))
  }
})

test_that("a command's rows come back at once", {
  calls <- local_replay("sql-command")
  con <- replay_connect("sql-command")
  expect_identical(spark_sql(con, "SHOW DATABASES"), data.frame(namespace = "default"))
  view <- spark_sql(con, "CREATE OR REPLACE TEMPORARY VIEW zuspark_v AS SELECT 1 AS x")
  expect_s3_class(view, "data.frame")
  expect_identical(nrow(view), 0L)
  spark_disconnect(con)
  expect_identical(sum(calls$methods == "ExecutePlan"), 2L)
})

test_that("an empty result keeps its columns", {
  local_replay("sql-empty")
  con <- replay_connect("sql-empty")
  df <- spark_collect(spark_sql(con, "SELECT id FROM range(3) WHERE id > 99"))
  expect_identical(names(df), "id")
  expect_identical(nrow(df), 0L)
  spark_disconnect(con)
})

test_that("spark_fetch() returns a zuarrow stream of the same rows", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  stream <- spark_fetch(q)
  expect_s3_class(stream, "nanoarrow_array_stream")
  expect_identical(zuarrow::arrow_to_r(stream)$s, as.character(0:4))
  spark_disconnect(con)
})

test_that("as.data.frame() on a query is spark_collect()", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_identical(as.data.frame(q)$twice, as.numeric(0:4 * 2))
  spark_disconnect(con)
})

test_that("spark_execute() runs and counts the rows", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  expect_identical(
    withVisible(spark_execute(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")),
    list(value = 5, visible = FALSE)
  )
  spark_disconnect(con)
})

test_that("a query prints its SQL and its last run", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_output(print(q), "not run yet")
  spark_collect(q)
  expect_output(print(q), "last run: 5 rows")
  spark_disconnect(con)
})

test_that("SQL and queries are checked", {
  local_replay("connect")
  con <- replay_connect("connect")
  expect_error(spark_sql(con, ""), "non-empty", class = "zuspark_error")
  expect_error(spark_sql(con, c("a", "b")), class = "zuspark_error")
  expect_error(spark_collect(data.frame()), "already a data frame", class = "zuspark_error")
  close_connection(con)
})

test_that("the encoded plans are stable", {
  plan <- sql_command_plan("SELECT id FROM range(5)")
  bytes <- zuproto::proto_encode(plan, "spark.connect.Plan", spark_pool())
  expect_snapshot({
    cat(paste(format(as.hexmode(as.integer(bytes)), width = 2), collapse = ""), "\n")
    cat(zuproto::proto_to_json(bytes, "spark.connect.Plan", spark_pool()), "\n")
  })

  relation <- decode_stream_fixture("sql-query", 3)[[1]]$sql_command_result$relation
  bytes <- zuproto::proto_encode(list(root = relation), "spark.connect.Plan", spark_pool())
  expect_snapshot({
    cat(paste(format(as.hexmode(as.integer(bytes)), width = 2), collapse = ""), "\n")
    cat(zuproto::proto_to_json(bytes, "spark.connect.Plan", spark_pool()), "\n")
  })
})

test_that("spark_execute() refuses batches without row_count that hold rows (#153)", {
  # A missing row_count is 0, and these batches hold rows: counting them
  # as none, as spark_execute() did, hid the server's error.
  local_replay("sql-query", responses = list(`5` = function(messages) {
    for (i in seq_along(messages)) {
      messages <- edit_response(messages, i, function(x) {
        if (!is.null(x$arrow_batch)) x$arrow_batch$row_count <- NULL
        x
      })
    }
    messages
  }))
  con <- replay_connect("sql-query")
  expect_error(
    spark_execute(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)"),
    class = "zuspark_protocol_error"
  )
  close_connection(con)

  # An empty result's one batch holds no rows and counts none.
  local_replay("sql-empty")
  con <- replay_connect("sql-empty")
  expect_identical(spark_execute(con, "SELECT id FROM range(3) WHERE id > 99"), 0)
  close_connection(con)
})

test_that("each batch's row_count is checked against its rows, on every path (#153)", {
  # Without start_offset, as Spark 3.5 sends batches, so that only the
  # counts can tell. The batches hold 1, 1, 1 and 2 rows.
  lies <- list(
    # Wrong per batch, right in total.
    shifted = c(0, 2, 1, 2),
    # One batch says none.
    missing = c(0, 1, 1, 2)
  )
  verbs <- list(
    collect = function(con) spark_collect(spark_sql(con, query_sql())),
    fetch = function(con) spark_fetch(spark_sql(con, query_sql())),
    execute = function(con) spark_execute(con, query_sql())
  )
  for (lie in names(lies)) {
    counts <- lies[[lie]]
    for (verb in names(verbs)) {
      local_replay("sql-query", responses = list(`5` = function(messages) {
        k <- 0L
        edit_batches(without_offsets(messages), function(b) {
          k <<- k + 1L
          b$row_count <- counts[[k]]
          b
        })
      }))
      con <- replay_connect("sql-query")
      expect_error(verbs[[verb]](con), class = "zuspark_protocol_error", label = paste(lie, verb))
      close_connection(con)
    }
  }

  # The true counts, without start_offset, pass on every path.
  for (verb in names(verbs)) {
    local_replay("sql-query", responses = list(`5` = without_offsets))
    con <- replay_connect("sql-query")
    expect_no_error(verbs[[verb]](con))
    close_connection(con)
  }
})

test_that("a SqlCommandResult holds a query's relation or a command's rows, nothing else (#154)", {
  with_relation <- function(relation) {
    list(`3` = function(messages) {
      edit_response(messages, which_response(messages, "sql_command_result"), function(x) {
        x$sql_command_result$relation <- relation
        x
      })
    })
  }
  # Spark 4.2.1's handleSqlCommand sends `sql` or `local_relation` only.
  refused <- list(
    empty = list(),
    common_only = list(common = list(plan_id = 1)),
    unknown = list(range = list(start = 0, end = 3, step = 1)),
    cached_remote = list(cached_remote_relation = list(relation_id = "r1")),
    cached_local = list(cached_local_relation = list(hash = "abc"))
  )
  for (name in names(refused)) {
    local_replay("sql-query", responses = with_relation(refused[[name]]))
    con <- replay_connect("sql-query")
    expect_error(spark_sql(con, query_sql()), class = "zuspark_protocol_error", label = name)
    close_connection(con)
  }

  # RelationCommon beside the relation is no reason to refuse it.
  relation <- decode_stream_fixture("sql-query", 3)[[1]]$sql_command_result$relation
  relation$common <- list(plan_id = 1)
  local_replay("sql-query", responses = with_relation(relation))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  expect_s3_class(q, "zuspark_query")
  expect_identical(q$relation$sql$query, query_sql())
  close_connection(con)
})

test_that("Arrow data holding more than one IPC stream is a protocol error (#148)", {
  # A command's rows, a local relation, are one IPC stream; zuarrow reads
  # the first stream of several and ignores the rest.
  with_rows <- function(f) {
    list(`3` = function(messages) {
      edit_response(messages, which_response(messages, "sql_command_result"), function(x) {
        x$sql_command_result$relation$local_relation$data <- f(x$sql_command_result$relation$local_relation$data)
        x
      })
    })
  }
  other <- zuarrow::arrow_write(data.frame(x = 1:3), format = "stream")
  refused <- list(
    twice = function(d) c(d, d),
    another_stream = function(d) c(d, other),
    bytes_after_end = function(d) c(d, raw(8))
  )
  for (name in names(refused)) {
    local_replay("sql-command", responses = with_rows(refused[[name]]))
    con <- replay_connect("sql-command")
    expect_error(spark_sql(con, "SHOW DATABASES"), class = "zuspark_protocol_error", label = name)
    close_connection(con)
  }
  # One stream, with its end-of-stream marker or without, is read.
  for (f in list(identity, function(d) head(d, -8L))) {
    local_replay("sql-command", responses = with_rows(f))
    con <- replay_connect("sql-command")
    expect_identical(spark_sql(con, "SHOW DATABASES"), data.frame(namespace = "default"))
    close_connection(con)
  }

  # The same holds for every ArrowBatch, whose row_count counts the first
  # stream's rows only.
  local_replay("sql-query", responses = list(`5` = function(messages) {
    edit_batches(messages, function(batch) {
      batch$data <- c(batch$data, batch$data)
      batch
    })
  }))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  expect_error(spark_collect(q), class = "zuspark_protocol_error")
  close_connection(con)
})

test_that("a re-run that fails leaves no rows or metrics of the run before it (#145)", {
  answer <- "rows"
  local_fake_spark(
    rows = function(sql) data.frame(a = 1:3),
    hooks = list(ExecutePlan = function(request, default) {
      messages <- default()
      if (is.null(request$plan$root)) {
        return(messages)
      }
      switch(
        answer,
        rows = edit_response(messages, 1L, function(x) {
          x$metrics <- list(metrics = list(list(name = "LocalTableScan", plan_id = 1)))
          x$observed_metrics <- list(list(name = "rows_seen"))
          x
        }),
        error = list(spark_status_condition()),
        # The end of the run, with no batch before it.
        empty = messages[2L]
      )
    })
  )
  con <- fake_connect()
  q <- spark_sql(con, "SELECT a FROM t")
  failed <- c(error = "zuspark_sql_error", empty = "zuspark_protocol_error")
  for (how in names(failed)) {
    for (verb in c("spark_collect", "spark_fetch")) {
      answer <- "rows"
      expect_identical(spark_collect(q), data.frame(a = 1:3))
      expect_identical(q$rows, 3)
      expect_false(is.null(q$metrics))
      expect_length(q$observed_metrics, 1L)

      answer <- how
      expect_error(match.fun(verb)(q), class = failed[[how]])
      expect_null(q$rows)
      expect_null(q$metrics)
      expect_identical(q$observed_metrics, list())
      expect_identical(q$skipped, 0L)
      expect_identical(q$reattaches, 0L)
      expect_output(print(q), "not run yet", fixed = TRUE)
    }
  }
})

test_that("a query's row count prints in full, and so do the counts in errors, in a hostile session too (#142)", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  # Each execution answers for the operation the fixture was recorded with.
  op <- decode_fixture("sql-query", 5, "request")$operation_id
  local_mocked_bindings(new_operation_id = function() op)
  check <- function() {
    for (rows in list(list(1e5, "100000"), list(2^53, "9007199254740992"), list(1234567, "1234567"))) {
      q$rows <- rows[[1]]
      expect_output(print(q), sprintf("(last run: %s rows)", rows[[2]]), fixed = TRUE)
    }
    # A start_offset that is not the running total names both counts.
    script_execution(con, list(edit_response(query_messages(), which_response(query_messages(), "arrow_batch"), function(x) {
      x$arrow_batch$start_offset <- 1e5
      x
    })))
    err <- expect_error(spark_collect(q), class = "zuspark_protocol_error")
    expect_match(conditionMessage(err), "starts at row 100000, but 0 rows", fixed = TRUE)
  }
  check()
  withr::local_options(OutDec = ",", scipen = -5, digits = 3)
  withr::local_locale(c(LC_COLLATE = "C", LC_CTYPE = "C", LC_TIME = "C"))
  check()
  close_connection(con)
})
