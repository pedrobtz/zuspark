# DBItest, the DBI specification's own tests (#111), for test-dbitest.R,
# which runs them through the fake server (helper-fake-spark.R) in R CMD
# check. The cases only Spark can answer (dbitest_live_cases()) wait on
# a live run that passes, #167.

# The cases zuspark skips, each a DBItest case name or a pattern of them
# (as DBItest's `skip` reads it, so a numbered suffix matches too), with
# its reason. Each is a decision the design records. test-dbitest.R holds
# each to "still does not pass", so a change that makes one pass shows.
dbitest_skips <- c(
  package_name = "the package is zuspark, with the portfolio's zu prefix, not R",
  package_dependencies = "DBI is in Suggests, so that the spark_*() verbs need no DBI (D5)",
  reexport = "DBI's generics are not re-exported: DBI is in Suggests (D5)",
  "connect_bigint_.*" = "dbConnect() takes no `bigint`: how a BIGINT arrives is zuarrow's rule, set by `lossy` (D10)",
  # Parameters: check_no_params() refuses them.
  compliance = "it asks for a dbBind() method: no parameterised queries in 0.1.0 (D5)",
  "(send_query|get_query|send_statement|execute)_params" = "no parameterised queries in 0.1.0 (D5)",
  "(arrow_|stream_|arrow_stream_)?bind_(?!formals$|empty$).*" = "no parameterised queries in 0.1.0 (D5)",
  # Transactions: dbBegin() is an error.
  "begin_(commit|rollback)_return_value|begin_begin|begin_(write_)?(commit|rollback|disconnect)" = "Spark has no transactions (D5)",
  "with_transaction_(return_value|error_nested|success|failure|break|side_effects)" = "Spark has no transactions (D5)",
  # dbListObjects() is DBI's default, which lists tables and no schemas,
  # so the case skips itself, and live.yaml takes a skip for a failure.
  list_objects_features = "dbListObjects() is DBI's default: no schemas, so the case skips itself",
  # TIME: exact conversion of the time types waits on zutempo (zutempo#94).
  "data_time(_current)?|(append_)?roundtrip_time" = "no TIME in 0.1.0: the time types wait on zutempo#94"
)

# The cases the fake cannot answer, with why: it holds no tables, and
# evaluates only DBItest's trivial queries (a list of numbers, a UNION ALL
# of them, none of their rows), so it cannot judge SQL, types or quoting
# round trips. A live run of these against Spark is #167.
dbitest_live_only <- c(
  "data_(?!type_).*" = "Spark's types: the fake has numbers only",
  "data_type_(driver|connection)" = "Spark's types: the fake has numbers only",
  "quote_(string|literal)_(roundtrip|na|na_is_null|empty)|quote_identifier(_string|_special)?" = "a round trip through Spark's parser",
  "(read|create|append|write|overwrite|exists|remove|list)_table.*|create_roundtrip_.*|append_roundtrip_.*|roundtrip_.*" = "tables",
  "temporary_table|table_visible_in_other_connection|list_objects_.*|list_fields.*" = "tables",
  "column_info(_row_names)?|rows_affected_statement" = "tables"
)

# The cases of each family that need no answer from the server: the fake
# runs them though their family is live-only. Reading and removing a table
# on a closed connection write the table first.
dbitest_offline_anyway <- "(?!(read|remove)_table_).*_(formals|closed_connection|invalid_connection)"

# Patterns as one alternation, for `run_only`.
dbitest_any <- function(patterns) {
  paste0("(?:", paste(patterns, collapse = "|"), ")(?:|_[0-9]+)")
}

# The run_only patterns of a run through the fake, and of a live run.
dbitest_fake_cases <- function() {
  skips <- dbitest_any(names(dbitest_skips))
  c(
    paste0(
      "(?!",
      dbitest_any(c(names(dbitest_skips), names(dbitest_live_only))),
      "$).*"
    ),
    paste0("(?!", skips, "$)", dbitest_offline_anyway)
  )
}
dbitest_live_cases <- function() {
  paste0(
    "(?!",
    dbitest_any(names(dbitest_skips)),
    "$)",
    dbitest_any(names(dbitest_live_only))
  )
}

# Spark's own spelling of a union, a date and a timestamp, and `?`, its
# positional parameter marker, so that the parameter cases run (and fail)
# rather than skip themselves. DBI's Arrow methods are DBI's defaults over
# dbSendQuery(), not zuspark's (its Arrow route is spark_fetch(), D6), so
# test_arrow() is not run.
dbitest_context <- function(url, ...) {
  DBItest::make_context(
    spark_driver(),
    list(url = url, ...),
    tweaks = DBItest::tweaks(
      constructor_name = "spark_driver",
      constructor_relax_args = TRUE,
      union = function(x) paste(x, collapse = " UNION ALL "),
      placeholder_pattern = "?",
      date_cast = function(x) paste0("CAST('", x, "' AS DATE)"),
      timestamp_cast = function(x) paste0("CAST('", x, "' AS TIMESTAMP)"),
      time_typed = FALSE,
      dbitest_version = as.character(utils::packageVersion("DBItest"))
    ),
    name = "zuspark",
    default_skip = character()
  )
}

# DBItest's suites but Arrow, as test_all() runs them.
dbitest_run <- function(ctx, run_only) {
  for (suite in c(
    "getting_started",
    "driver",
    "connection",
    "result",
    "sql",
    "meta",
    "transaction",
    "compliance"
  )) {
    getExportedValue("DBItest", paste0("test_", suite))(
      run_only = run_only,
      ctx = ctx
    )
  }
  invisible()
}

# DBItest's cases matching `run_only`, run and reported to a ListReporter:
# each case's name and whether it failed or skipped itself.
dbitest_outcomes <- function(ctx, run_only) {
  rep <- testthat::ListReporter$new()
  testthat::with_reporter(rep, {
    rep$start_file("dbitest")
    dbitest_run(ctx, run_only)
    rep$end_file()
  })
  res <- as.data.frame(rep$get_results())
  data.frame(
    test = sub("^DBItest\\[zuspark\\]: [^:]*: ", "", res$test),
    failed = res$failed > 0 | res$error,
    skipped = res$skipped
  )
}

# The rows of DBItest's trivial queries, for the fake: numbers, each named
# by AS or else by its own text (as Spark names it), a UNION ALL of such
# lists, ordered by a column, or none of the rows of one (`WHERE (1 = 0)`).
# Anything else has no rows.
dbitest_rows <- function(sql) {
  order <- regmatches(
    sql,
    regexec("\\s+ORDER BY\\s+(\\w+)\\s*$", sql, perl = TRUE)
  )[[1L]]
  sql <- sub("\\s+ORDER BY\\s+\\w+\\s*$", "", sql, perl = TRUE)
  none <- "^SELECT \\* FROM \\((.*)\\) AS \\w+ WHERE \\(1 = 0\\)\\s*$"
  empty <- grepl(none, sql, perl = TRUE)
  sql <- sub(none, "\\1", sql, perl = TRUE)
  item <- "^\\s*(-?[0-9]+(?:\\.[0-9]+)?)(?:\\s+(?:AS|as)\\s+(\\w+|`[^`]+`))?\\s*$"
  one <- function(part) {
    if (!grepl("^\\s*SELECT\\s", part, ignore.case = TRUE)) {
      return(NULL)
    }
    items <- strsplit(
      sub("^\\s*SELECT\\s+", "", part, ignore.case = TRUE),
      ","
    )[[1L]]
    m <- regmatches(items, regexec(item, items, perl = TRUE))
    if (!length(m) || any(lengths(m) != 3L)) {
      return(NULL)
    }
    values <- lapply(m, function(x) as.numeric(x[[2L]]))
    names <- vapply(
      m,
      function(x) if (nzchar(x[[3L]])) gsub("`", "", x[[3L]]) else x[[2L]],
      ""
    )
    structure(values, names = names, class = "data.frame", row.names = 1L)
  }
  rows <- lapply(strsplit(sql, "\\s+UNION ALL\\s+", perl = TRUE)[[1L]], one)
  if (!length(rows) || any(vapply(rows, is.null, NA))) {
    return(data.frame())
  }
  # A union's columns are named by its first part.
  rows <- lapply(rows, function(r) stats::setNames(r, names(rows[[1L]])))
  df <- do.call(rbind, rows)
  if (length(order) == 2L) {
    df <- df[order(df[[order[[2L]]]]), , drop = FALSE]
  }
  rownames(df) <- NULL
  if (empty) df[0L, , drop = FALSE] else df
}

# Spark's answer to a statement whose first word it does not know, as
# DBItest's syntax error cases send ("SELLECT").
dbitest_hooks <- function() {
  known <- "^\\s*(\\(|SELECT|WITH|VALUES|FROM|TABLE|CREATE|DROP|INSERT|SET|SHOW|DESCRIBE)\\b"
  list(ExecutePlan = function(request, default) {
    command <- request$plan$command$sql_command
    sql <- command$input$sql$query %||% command$sql
    if (!is.null(sql) && !grepl(known, sql, ignore.case = TRUE, perl = TRUE)) {
      return(list(spark_status_condition(
        "PARSE_SYNTAX_ERROR",
        "42601",
        sprintf(
          "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.",
          sub("\\s.*", "", sql)
        ),
        "{}"
      )))
    }
    default()
  })
}
