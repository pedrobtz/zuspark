# DBI and dbplyr (design D5, Stage 11), offline: quoting, literals, and the
# DBI methods over the recorded scenarios.

test_that("Spark SQL quoting: backticks, and strings with backslash escapes", {
  expect_identical(spark_quote_identifier(c("a", "odd `name`")), c("`a`", "`odd ``name```"))
  expect_identical(
    spark_quote_string(c("it's", "back\\slash", NA)),
    c("'it\\'s'", "'back\\\\slash'", "NULL")
  )
})

test_that("R vectors become Spark types and cast literals", {
  expect_identical(
    vapply(list(TRUE, 1L, 1.5, "a", as.Date("2026-11-07"), Sys.time(), factor("x"), list(as.raw(1))), spark_data_type, ""),
    c("BOOLEAN", "INT", "DOUBLE", "STRING", "DATE", "TIMESTAMP", "STRING", "BINARY")
  )
  expect_identical(spark_literals(c(1L, NA)), c("CAST(1 AS INT)", "CAST(NULL AS INT)"))
  expect_identical(spark_literals(100000), "CAST(100000D AS DOUBLE)")
  expect_identical(spark_literals(c(TRUE, NA)), c("CAST(TRUE AS BOOLEAN)", "CAST(NULL AS BOOLEAN)"))
  expect_identical(spark_literals(as.Date("2026-11-07")), "CAST('2026-11-07' AS DATE)")
  expect_identical(spark_literals(list(as.raw(c(0xca, 0xfe)))), "CAST(X'cafe' AS BINARY)")
  expect_error(spark_data_type(complex(1)), class = "zuspark_error")
})

test_that("a data frame becomes a VALUES select, or a typed empty one", {
  expect_identical(
    spark_values_select(data.frame(x = 1:2, y = c("a", NA))),
    "SELECT * FROM VALUES (CAST(1 AS INT), CAST('a' AS STRING)), (CAST(2 AS INT), CAST(NULL AS STRING)) AS t(`x`, `y`)"
  )
  expect_identical(
    spark_values_select(data.frame(x = integer())),
    "SELECT CAST(NULL AS INT) AS `x` WHERE 1 = 0"
  )
  expect_error(spark_values_select(data.frame()), class = "zuspark_error")
})

test_that("spark_driver() needs DBI", {
  local_mocked_bindings(dbi_ready = function() FALSE)
  expect_error(spark_driver(), class = "zuspark_error")
})

test_that("a DBI connection runs queries and fetches them in chunks", {
  skip_if_not_installed("DBI")
  local_replay("sql-query")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("sql-query"))
  expect_true(methods::is(con, "DBIConnection"))
  expect_true(DBI::dbIsValid(con))
  expect_identical(spark_version(con), "4.2.1")

  res <- DBI::dbSendQuery(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_identical(DBI::dbGetStatement(res), "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_false(DBI::dbHasCompleted(res))
  first <- DBI::dbFetch(res, n = 2)
  expect_identical(first$id, c(0, 1))
  rest <- DBI::dbFetch(res)
  expect_identical(rest$id, c(2, 3, 4))
  expect_true(DBI::dbHasCompleted(res))
  expect_identical(DBI::dbGetRowCount(res), 5L)
  expect_true(DBI::dbClearResult(res))
  expect_false(DBI::dbIsValid(res))
  expect_error(DBI::dbFetch(res), class = "zuspark_error")

  expect_true(DBI::dbDisconnect(con))
  expect_false(DBI::dbIsValid(con))
})

test_that("dbGetQuery() returns a command's rows, and params are refused", {
  skip_if_not_installed("DBI")
  local_replay("sql-command")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("sql-command"))
  expect_identical(DBI::dbGetQuery(con, "SHOW DATABASES"), data.frame(namespace = "default"))
  expect_error(DBI::dbGetQuery(con, "SELECT ?", params = list(1)), class = "zuspark_error")
})

test_that("DBI quoting and types follow Spark", {
  skip_if_not_installed("DBI")
  local_replay("connect")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("connect"))
  expect_identical(as.character(DBI::dbQuoteIdentifier(con, "a b")), "`a b`")
  expect_identical(as.character(DBI::dbQuoteIdentifier(con, DBI::Id(schema = "s", table = "t"))), "`s`.`t`")
  expect_identical(as.character(DBI::dbQuoteString(con, "it's")), "'it\\'s'")
  expect_identical(as.character(DBI::dbQuoteLiteral(con, 1L)), "CAST(1 AS INT)")
  expect_identical(DBI::dbDataType(con, data.frame(a = 1L, b = "x")), c(a = "INT", b = "STRING"))
  expect_identical(DBI::dbDataType(spark_driver(), TRUE), "BOOLEAN")
  expect_error(DBI::dbBegin(con), class = "zuspark_error")
  expect_error(DBI::dbCommit(con), class = "zuspark_error")
  expect_error(DBI::dbRollback(con), class = "zuspark_error")
  expect_error(DBI::dbConnect(spark_driver(), con = list()), class = "zuspark_error")
  expect_identical(DBI::dbGetInfo(con)$db.version, "4.2.1")
})

test_that("dbplyr translates for a zuspark connection with its Spark SQL backend", {
  skip_if_not_installed("DBI")
  skip_if_not_installed("dbplyr")
  skip_if_not_installed("dplyr")
  local_replay("connect")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("connect"))
  lazy <- dbplyr::tbl_lazy(data.frame(day = 1L, amount = 1), con = con, name = "sales")
  q <- dplyr::summarise(
    dplyr::group_by(dplyr::filter(lazy, amount > 2), day),
    n = dplyr::n(), med = stats::median(amount, na.rm = TRUE)
  )
  sql <- as.character(dbplyr::sql_render(q))
  expect_match(sql, "FROM `sales`", fixed = TRUE)
  expect_match(sql, "MEDIAN(`amount`)", fixed = TRUE)
  expect_identical(dbplyr::dbplyr_edition(con), 2L)
  expect_match(dbplyr::db_connection_describe(con), "^Spark 4.2.1 at ")
})

test_that("literals: doubles one at a time, specials, instants, integer64 and NULL blobs", {
  expect_identical(
    spark_literals(c(Inf, -Inf, NaN, NA, 1e-300, 0.1)),
    c(
      "CAST('Infinity' AS DOUBLE)", "CAST('-Infinity' AS DOUBLE)", "CAST('NaN' AS DOUBLE)",
      "CAST(NULL AS DOUBLE)", sprintf("CAST(%.17gD AS DOUBLE)", 1e-300), sprintf("CAST(%.17gD AS DOUBLE)", 0.1)
    )
  )
  # Each value alone: a large neighbour doesn't change another's notation.
  expect_identical(spark_literals(c(1, 1e300))[[1]], spark_literals(1))
  expect_identical(
    spark_literals(as.POSIXct("2026-11-07 12:00:00", tz = "UTC")),
    "CAST(timestamp_micros(1794052800000000) AS TIMESTAMP)"
  )
  expect_identical(spark_literals(list(as.raw(1), NULL))[[2]], "CAST(NULL AS BINARY)")
  # A stand-in: loading bit64 would change how zuarrow converts BIGINT for
  # every later test.
  expect_identical(spark_data_type(structure(0, class = "integer64")), "BIGINT")
})

test_that("zero-length quoting is zero-length, and an NA identifier an error", {
  expect_identical(spark_quote_string(character()), character())
  expect_identical(spark_quote_identifier(character()), character())
  expect_error(spark_quote_identifier(NA_character_), class = "zuspark_error")
})

test_that("durations are refused with a reason, and field.types override types", {
  expect_error(spark_data_type(as.difftime(1, units = "secs")), class = "zuspark_error")
  expect_match(
    spark_values_select(data.frame(a = 1:2), types = c(a = "BIGINT")),
    "CAST(1 AS BIGINT)", fixed = TRUE
  )
  expect_error(spark_values_select(data.frame(a = 1), types = c(b = "INT")), class = "zuspark_error")
})

test_that("a statement result has NA rows affected, a query 0, and cleared results refuse use", {
  skip_if_not_installed("DBI")
  local_replay("sql-query")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("sql-query"))
  res <- DBI::dbSendQuery(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_identical(DBI::dbGetRowsAffected(res), 0L)
  for (n in list(NA_character_, "a", -2, 1.5)) {
    expect_error(DBI::dbFetch(res, n), class = "zuspark_error")
  }
  # DBI: n = NA is as many rows as the driver likes, at least one (#111).
  expect_identical(nrow(DBI::dbFetch(res, NA)), 5L)
  DBI::dbClearResult(res)
  expect_error(DBI::dbHasCompleted(res), class = "zuspark_error")
  expect_error(DBI::dbGetStatement(res), class = "zuspark_error")
  expect_error(DBI::dbColumnInfo(res), class = "zuspark_error")
  expect_warning(DBI::dbClearResult(res), "already cleared")
})

test_that("dbConnect() refuses other drivers' arguments instead of sending them as headers", {
  skip_if_not_installed("DBI")
  expect_error(DBI::dbConnect(spark_driver(), "sc://fixture.invalid", bigint = "integer"), class = "zuspark_error")
})

test_that("loading zuspark does not load dbplyr", {
  skip_if_not_installed("dbplyr")
  script <- "loadNamespace('zuspark'); cat(isNamespaceLoaded('dbplyr'))"
  skip_if(!"zuspark" %in% rownames(utils::installed.packages()), "zuspark is not installed")
  rscript <- file.path(R.home("bin"), "Rscript")
  out <- system2(rscript, c("-e", shQuote(script)), stdout = TRUE, stderr = FALSE)
  expect_identical(utils::tail(out, 1), "FALSE")
})

test_that("a `$` in a string literal is written as \\u0024, out of reach of variable substitution (#124)", {
  expect_identical(
    spark_quote_string(dollar_strings),
    c(
      "'\\u0024{x}'", "'price \\u0024{amount}'", "'\\u0024\\u0024{x}'", "'\\u0024{env:HOME}'",
      "'\\u0024{system:java.version}'", "'\\u0024{spark.app.name}'", "'a\\u0024b'", "'\\u0024'",
      "'back\\\\\\u0024{x}'", "'it\\'s \\u0024{x}'"
    )
  )
  expect_false(any(grepl("$", spark_literals(dollar_strings), fixed = TRUE)))
  expect_false(any(grepl("$", spark_literals(factor(dollar_strings)), fixed = TRUE)))
})

test_that("an identifier with `${` is refused, and a lone `$` is kept (#124)", {
  for (name in c("${x}", "${spark.app.name}", "a${b", "$${x}")) {
    expect_error(spark_quote_identifier(name), class = "zuspark_error")
  }
  expect_identical(spark_quote_identifier(c("$x", "a$", "{x}")), c("`$x`", "`a$`", "`{x}`"))
  expect_error(spark_values_select(data.frame(`${x}` = 1, check.names = FALSE)), class = "zuspark_error")
})

test_that("DBI sends `$` in strings as \\u0024 and refuses `${` in identifiers (#124)", {
  skip_if_not_installed("DBI")
  calls <- local_replay("sql-command")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("sql-command"))
  sent_sql <- function(n) calls$requests[[n]]$plan$command$sql_command$input$sql$query

  DBI::dbAppendTable(con, "t", data.frame(s = c("price ${amount}", "${env:HOME}")))
  expect_identical(
    sent_sql(3),
    "INSERT INTO `t` (`s`) SELECT * FROM VALUES (CAST('price \\u0024{amount}' AS STRING)), (CAST('\\u0024{env:HOME}' AS STRING)) AS t(`s`)"
  )
  DBI::dbGetQuery(con, paste(
    "SELECT", DBI::dbQuoteString(con, "${spark.app.name}"), "AS a,", DBI::dbQuoteLiteral(con, "$${x}"), "AS b"
  ))
  expect_identical(sent_sql(5), "SELECT '\\u0024{spark.app.name}' AS a, CAST('\\u0024\\u0024{x}' AS STRING) AS b")

  expect_error(DBI::dbQuoteIdentifier(con, "${spark.app.name}"), class = "zuspark_error")
  expect_error(DBI::dbQuoteIdentifier(con, DBI::Id(schema = "s", table = "${x}")), class = "zuspark_error")
  expect_error(DBI::dbAppendTable(con, "${x}", data.frame(s = "a")), class = "zuspark_error")
  expect_error(DBI::dbAppendTable(con, "t", data.frame(`${x}` = "a", check.names = FALSE)), class = "zuspark_error")
  expect_identical(sum(calls$methods == "ExecutePlan"), 2L)
})

test_that("dbplyr's string literals and identifiers are zuspark's quoting (#125)", {
  skip_if_not_installed("DBI")
  skip_if_not_installed("dbplyr")
  skip_if_not_installed("dplyr")
  calls <- local_replay("sql-command")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("sql-command"))
  x <- c("back\\slash", "C:\\new\\table", "it's", "${x}", "$${spark.app.name}")
  quoted <- as.character(DBI::dbQuoteString(con, x))

  expect_identical(as.character(dbplyr::escape(x, con = con, parens = FALSE, collapse = NULL)), quoted)
  expect_identical(as.character(dbplyr::sql_escape_string(con, x)), quoted)
  expect_identical(
    as.character(dbplyr::sql_escape_ident(con, c("a b", "odd `name`"))),
    as.character(DBI::dbQuoteIdentifier(con, c("a b", "odd `name`")))
  )
  expect_error(dbplyr::sql_escape_ident(con, "${x}"), class = "zuspark_error")

  lazy <- dbplyr::tbl_lazy(data.frame(s = "a"), con = con, name = "t")
  sql <- as.character(dbplyr::sql_render(dplyr::filter(lazy, s == !!x[[1]] | s %in% !!x)))
  expect_match(sql, paste0("`s` = ", quoted[[1]]), fixed = TRUE)
  expect_match(sql, paste0("`s` IN (", paste(quoted, collapse = ", "), ")"), fixed = TRUE)

  # What copy_to() sends: the CREATE VIEW, as the server received it.
  dplyr::copy_to(con, data.frame(s = x), "zuspark_copy", overwrite = TRUE)
  sent <- calls$requests[[3]]$plan$command$sql_command$input$sql$query
  expect_match(sent, "^CREATE OR REPLACE TEMPORARY VIEW `zuspark_copy` AS")
  for (q in quoted) {
    expect_match(sent, paste0("(", q, ")"), fixed = TRUE)
  }
  expect_false(grepl("${", sent, fixed = TRUE))
})

test_that("integer64 is written as its decimal text without bit64 loaded (#126)", {
  expect_false(isNamespaceLoaded("bit64"))
  x <- integer64_from_hex(names(int64_cases))
  expected <- ifelse(is.na(int64_cases), "CAST(NULL AS BIGINT)", sprintf("CAST(%s AS BIGINT)", int64_cases))
  expect_identical(spark_literals(x), unname(expected))
  # Without bit64, `[` and data.frame() drop the class: build them by hand.
  df <- data.frame(i = 1:2)
  df$x <- integer64_from_hex(names(int64_cases)[1:2])
  expect_identical(
    spark_values_select(df),
    "SELECT * FROM VALUES (CAST(1 AS INT), CAST(1 AS BIGINT)), (CAST(2 AS INT), CAST(-1 AS BIGINT)) AS t(`i`, `x`)"
  )
  # What spark_config() and spark_connect()'s `...` send.
  for (i in seq_along(int64_cases)) {
    one <- integer64_from_hex(names(int64_cases)[[i]])
    if (is.na(int64_cases[[i]])) {
      expect_null(scalar_text(one))
      expect_error(config_value(one), class = "zuspark_error")
    } else {
      expect_identical(scalar_text(one), int64_cases[[i]])
      expect_identical(config_value(one), int64_cases[[i]])
    }
  }
  expect_identical(
    append_url_params("sc://h", list(n = integer64_from_hex("4000000000000000"))),
    "sc://h/;n=4611686018427387904"
  )
  expect_identical(spark_literals(structure(numeric(), class = "integer64")), character())
})

test_that("spark_config() sends integer64 as its value, and unsets only for bit64's NA (#126)", {
  calls <- local_replay("session")
  con <- replay_connect("session")
  spark_config(
    con,
    zuspark.a = integer64_from_hex("4000000000000000"),
    zuspark.b = integer64_from_hex("7ff00000000007a2")
  )
  expect_identical(
    calls$requests[[4]]$operation$set$pairs,
    list(
      list(key = "zuspark.a", value = "4611686018427387904"),
      list(key = "zuspark.b", value = "9218868437227407266")
    )
  )
  spark_config(con, zuspark.c = integer64_from_hex("8000000000000000"))
  expect_identical(calls$requests[[6]]$operation$unset$keys, "zuspark.c")
  expect_identical(calls$methods[3:6], rep("Config", 4))
})

test_that("integer64 literals agree with bit64's own text, from a session that has it (#126)", {
  skip_if(!nzchar(system.file(package = "bit64")), "bit64 is not installed")
  script <- paste(
    "set.seed(126); x <- c(bit64::runif64(300), bit64::as.integer64(c(1, -1, 0, NA)));",
    "hex <- vapply(seq_along(x), function(i) paste(rev(writeBin(unclass(x)[i], raw(), endian = 'little')), collapse = ''), '');",
    "cat(paste(hex, as.character(x)), sep = '\\n')"
  )
  rscript <- file.path(R.home("bin"), "Rscript")
  out <- system2(rscript, c("-e", shQuote(script)), stdout = TRUE, stderr = FALSE)
  expect_length(out, 304L)
  parts <- strsplit(out, " ", fixed = TRUE)
  hex <- vapply(parts, `[[`, "", 1L)
  text <- vapply(parts, `[[`, "", 2L)
  expected <- ifelse(text == "NA", "CAST(NULL AS BIGINT)", sprintf("CAST(%s AS BIGINT)", text))
  expect_identical(spark_literals(integer64_from_hex(hex)), expected)
  expect_false(isNamespaceLoaded("bit64"))
})

test_that("a list column is BINARY only when it holds raw vectors, and POSIXlt is an instant (#127)", {
  blob <- structure(list(as.raw(1:2), NULL), ptype = raw(), class = c("blob", "vctrs_list_of", "vctrs_vctr", "list"))
  accepted <- list(
    list(list(as.raw(1:3), NULL), c("CAST(X'010203' AS BINARY)", "CAST(NULL AS BINARY)")),
    list(I(list(as.raw(255))), "CAST(X'ff' AS BINARY)"),
    list(blob, c("CAST(X'0102' AS BINARY)", "CAST(NULL AS BINARY)")),
    list(as.raw(c(1, 255)), c("CAST(X'01' AS BINARY)", "CAST(X'ff' AS BINARY)"))
  )
  for (case in accepted) {
    expect_identical(spark_data_type(case[[1]]), "BINARY")
    expect_identical(spark_literals(case[[1]]), case[[2]])
  }

  refused <- list(
    list(1:3, 300L, "a"), list("a"), list(1L), list(as.raw(1), 1L), list(list(as.raw(1))),
    I(list(1:2)), numeric_version(c("1.2", "3")), data.frame(a = as.raw(1)), data.frame(a = 1:2)
  )
  for (x in refused) {
    expect_error(spark_data_type(x), class = "zuspark_error")
    expect_error(spark_literals(x), class = "zuspark_error")
    expect_error(spark_literals(x, "BINARY"), class = "zuspark_error")
  }

  t <- as.POSIXct(c("2026-11-07 12:00:00", NA), tz = "UTC")
  lt <- as.POSIXlt(t, tz = "America/Los_Angeles")
  expect_identical(spark_data_type(lt), "TIMESTAMP")
  expect_identical(
    spark_literals(lt),
    c("CAST(timestamp_micros(1794052800000000) AS TIMESTAMP)", "CAST(NULL AS TIMESTAMP)")
  )
  df_ct <- data.frame(i = 1:2)
  df_ct$t <- t
  df_lt <- data.frame(i = 1:2)
  df_lt$t <- lt
  expect_identical(spark_values_select(df_lt), spark_values_select(df_ct))
})

test_that("DBI refuses a column it can't write before sending anything (#127)", {
  skip_if_not_installed("DBI")
  calls <- local_replay("connect")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("connect"))
  df <- data.frame(i = 1:2)
  df$l <- list(1:3, "a")
  expect_error(DBI::dbWriteTable(con, "t", df, temporary = TRUE), class = "zuspark_error")
  expect_error(DBI::dbAppendTable(con, "t", df), class = "zuspark_error")
  expect_error(DBI::dbQuoteLiteral(con, list(1:3, 300L, "a")), class = "zuspark_error")
  expect_error(DBI::dbDataType(con, numeric_version("1.2")), class = "zuspark_error")
  expect_identical(calls$methods, c("Config", "AnalyzePlan"))
})

test_that("a matrix column is refused, not written as extra rows (#151)", {
  with_column <- function(col) {
    df <- data.frame(a = 1:2)
    df$m <- col
    df
  }
  for (col in list(matrix(1:4, 2), matrix(1:2, 2), array(1:2), data.frame(x = 1:2, y = 3:4))) {
    expect_error(spark_values_select(with_column(col)), class = "zuspark_error")
  }
  # With no rows too, where the table would be made with the wrong columns.
  for (col in list(matrix(1:4, 2), data.frame(x = 1:2, y = 3:4))) {
    expect_error(spark_values_select(with_column(col)[0, , drop = FALSE]), class = "zuspark_error")
  }
  # An AsIs list of raw vectors is one value per row.
  expect_identical(
    spark_values_select(with_column(I(list(as.raw(1), NULL)))),
    "SELECT * FROM VALUES (CAST(1 AS INT), CAST(X'01' AS BINARY)), (CAST(2 AS INT), CAST(NULL AS BINARY)) AS t(`a`, `m`)"
  )

  skip_if_not_installed("DBI")
  calls <- local_replay("connect")
  con <- DBI::dbConnect(spark_driver(), con = replay_connect("connect"))
  expect_error(DBI::dbWriteTable(con, "t", with_column(matrix(1:4, 2)), temporary = TRUE), class = "zuspark_error")
  expect_error(DBI::dbAppendTable(con, "t", with_column(matrix(1:4, 2))), class = "zuspark_error")
  expect_identical(calls$methods, c("Config", "AnalyzePlan"))
})

test_that("doubles are DOUBLE literals, -0 included, and read back as the same double (#143)", {
  expect_identical(spark_literals(-0), "CAST(-0D AS DOUBLE)")
  expect_identical(
    # 1e300 from its bits: R's own parser reads the text "1e300" as a
    # neighbouring double on some platforms (macOS arm64).
    spark_literals(c(0.1, 100000, double_from_hex("7e37e43c8800759c"), 1234567.891, 5e-324)),
    c(
      "CAST(0.10000000000000001D AS DOUBLE)", "CAST(100000D AS DOUBLE)",
      "CAST(1.0000000000000001e+300D AS DOUBLE)", "CAST(1234567.8910000001D AS DOUBLE)",
      "CAST(4.9406564584124654e-324D AS DOUBLE)"
    )
  )
  # Every double is a DOUBLE literal: without the D a literal is a DECIMAL
  # to Spark, or an integer, which has no -0. Its 17 significant digits
  # are C's guarantee of reading back as the same double; R's own parser
  # is not exact past 15 digits on every platform, so the read-back check
  # is near, and exact only for the zeros' signs.
  set.seed(143)
  x <- c(-0, 0, .Machine$double.xmax, -.Machine$double.xmin, 2^53 + 2, stats::rnorm(200) * 10^stats::runif(200, -300, 300))
  numbers <- literal_number(spark_literals(x))
  expect_true(all(grepl("^-?[0-9]+(\\.[0-9]+)?(e[-+][0-9]+)?D$", numbers)))
  expect_identical(numbers, paste0(sprintf("%.17g", x), "D"))
  back <- as.numeric(sub("D$", "", numbers))
  expect_identical(1 / back[1:2], c(-Inf, Inf))
  expect_equal(back[-3], x[-3])
})

test_that("a double cast to DECIMAL is written from its shortest exact text (#143)", {
  x <- c(0.1, 0.3, 1 / 3, -2.5, 1e20, 123456789.123, NA, 1e-5, 0, 2^53 + 2)
  expect_identical(
    spark_literals(x, "DECIMAL(38,20)"),
    sprintf("CAST(%s AS DECIMAL(38,20))", c(
      "0.1", "0.3", "0.3333333333333333", "-2.5", "100000000000000000000", "123456789.123", "NULL",
      "0.00001", "0", "9007199254740994"
    ))
  )
  for (type in c("decimal(10, 2)", "NUMERIC(5,1)", "DEC(3)", " Decimal")) {
    expect_identical(spark_literals(0.1, type), sprintf("CAST(0.1 AS %s)", type))
  }
  expect_match(
    spark_values_select(data.frame(x = c(0.1, 0.3)), types = c(x = "DECIMAL(38,20)")),
    "(CAST(0.1 AS DECIMAL(38,20))), (CAST(0.3 AS DECIMAL(38,20)))",
    fixed = TRUE
  )
  # Plain digits, no exponent (which Spark would read as a double), and
  # the same double when read back (near: see above for R's parser).
  set.seed(1430)
  y <- stats::rnorm(200) * 10^stats::runif(200, -10, 25)
  numbers <- literal_number(spark_literals(y, "DECIMAL(38,10)"))
  expect_true(all(grepl("^-?[0-9]+(\\.[0-9]+)?$", numbers)))
  expect_equal(as.numeric(numbers), y)
  # A cast to a type other than DECIMAL keeps the double literal.
  expect_identical(spark_literals(0.1, "FLOAT"), "CAST(0.10000000000000001D AS FLOAT)")
})

test_that("the value matrix becomes the same literals, in a hostile session too (#124, #126, #127, #143)", {
  check_literal_matrix()
  withr::local_options(OutDec = ",", scipen = -5, digits = 3)
  withr::local_locale(c(LC_COLLATE = "C", LC_CTYPE = "C", LC_TIME = "C"))
  check_literal_matrix()
})

test_that("latin1 text is quoted as UTF-8 outside a UTF-8 locale (#133)", {
  withr::local_locale(c(LC_CTYPE = "C"))
  for (tail in c("", "'s")) {
    latin1 <- paste0("caf\xe9", tail)
    Encoding(latin1) <- "latin1"
    utf8 <- paste0("caf\u00e9", tail)
    escaped <- paste0("caf\u00e9", sub("'", "\\\\'", tail))
    for (x in list(latin1, utf8)) {
      quoted <- spark_quote_string(x)
      expect_identical(charToRaw(quoted), charToRaw(enc2utf8(paste0("'", escaped, "'"))))
      expect_identical(Encoding(quoted), "UTF-8")
      expect_identical(charToRaw(spark_quote_identifier(x)), charToRaw(enc2utf8(paste0("`", utf8, "`"))))
      expect_identical(
        charToRaw(spark_literals(factor(x))),
        charToRaw(enc2utf8(paste0("CAST('", escaped, "' AS STRING)")))
      )
    }
  }
  # Bytes this locale can't read are refused rather than quoted as <c3>.
  # Where the locale reads the bytes after all (Windows' C locale is a
  # single-byte code page, and its R may stay UTF-8), they are quoted as
  # the locale reads them, in UTF-8.
  native <- rawToChar(as.raw(c(0x63, 0xc3, 0xa9)))
  as_read <- iconv(native, "", "UTF-8")
  if (!is.na(as_read)) {
    expect_identical(charToRaw(spark_quote_string(native)), c(as.raw(0x27), charToRaw(as_read), as.raw(0x27)))
    expect_identical(charToRaw(spark_quote_identifier(native)), c(as.raw(0x60), charToRaw(as_read), as.raw(0x60)))
  } else {
    expect_error(spark_quote_string(native), class = "zuspark_error")
    expect_error(spark_quote_identifier(native), class = "zuspark_error")
  }
})

test_that("a DBI result's rows are not kept on the connection, so saved queries and errors don't carry them (#140)", {
  skip_if_not_installed("DBI")
  marker <- "zuspark-row-marker-5e2b"
  local_fake_spark(rows = function(sql) data.frame(id = 1:3, s = marker))
  d <- DBI::dbConnect(spark_driver(), con = fake_connect())
  # Saved as a query or an error of the connection is: without the
  # transport binding, the fake's closure, which reaches this test's
  # `marker` (in use it is zuspark's own function).
  holds_rows <- function(x) {
    fake <- d@con$transport
    d@con$transport <- NULL
    on.exit(d@con$transport <- fake)
    length(grepRaw(marker, serialize(x, NULL), fixed = TRUE)) > 0L
  }
  q <- spark_sql(d, "SELECT 1 AS a")
  err <- as_zuspark_error(spark_status_condition(), d@con)
  expect_identical(err$con, d@con)

  expect_identical(DBI::dbGetQuery(d, "SELECT id, s FROM t")$s, rep(marker, 3L))
  expect_false(holds_rows(q))
  expect_false(holds_rows(err))

  # An open result, part fetched, then fetched to the end, then cleared:
  # the connection never holds its rows, and the result drops them once
  # they are all fetched.
  res <- DBI::dbSendQuery(d, "SELECT id, s FROM t")
  expect_identical(DBI::dbFetch(res, n = 1)$s, marker)
  expect_false(holds_rows(q))
  expect_false(holds_rows(err))
  expect_identical(DBI::dbFetch(res)$s, rep(marker, 2L))
  expect_true(DBI::dbHasCompleted(res))
  expect_false(holds_rows(res))
  expect_identical(DBI::dbFetch(res), data.frame(id = integer(), s = character()))
  DBI::dbClearResult(res)
  expect_false(holds_rows(q))
  expect_false(holds_rows(res))
})

test_that("disconnecting closes an open DBI result, and dbDisconnect() warns of it (#146)", {
  skip_if_not_installed("DBI")
  local_fake_spark()
  d <- DBI::dbConnect(spark_driver(), con = fake_connect())
  res <- DBI::dbSendQuery(d, "SELECT 1 AS a")
  expect_true(DBI::dbIsValid(res))
  expect_warning(DBI::dbDisconnect(d))
  expect_false(DBI::dbIsValid(res))
  expect_error(DBI::dbFetch(res), class = "zuspark_error")
  expect_error(DBI::dbHasCompleted(res), class = "zuspark_error")
  # A query on the closed connection is an error, and has no open result
  # to close.
  expect_no_warning(
    expect_error(DBI::dbSendQuery(d, "SELECT 1 AS a"), class = "zuspark_session_error")
  )

  # spark_disconnect() closes it too; a cleared result is no warning.
  d2 <- DBI::dbConnect(spark_driver(), con = fake_connect())
  res2 <- DBI::dbSendQuery(d2, "SELECT 1 AS a")
  expect_true(spark_disconnect(d2))
  expect_false(DBI::dbIsValid(res2))
  expect_error(DBI::dbFetch(res2), class = "zuspark_error")
  d3 <- DBI::dbConnect(spark_driver(), con = fake_connect())
  DBI::dbClearResult(DBI::dbSendQuery(d3, "SELECT 1 AS a"))
  expect_no_warning(DBI::dbDisconnect(d3))
})

test_that("an open DBI result stays open when the next query or statement fails (#146)", {
  skip_if_not_installed("DBI")
  local_fake_spark(hooks = list(ExecutePlan = function(request, default) {
    command <- request$plan$command$sql_command
    sql <- command$input$sql$query %||% command$sql %||% ""
    if (grepl("no_such_table", sql, fixed = TRUE)) list(spark_status_condition()) else default()
  }))
  d <- DBI::dbConnect(spark_driver(), con = fake_connect())
  res <- DBI::dbSendQuery(d, "SELECT 1 AS a")
  expect_no_warning(
    expect_error(DBI::dbSendQuery(d, "SELECT * FROM no_such_table"), class = "zuspark_sql_error")
  )
  expect_no_warning(
    expect_error(DBI::dbSendStatement(d, "DROP TABLE no_such_table"), class = "zuspark_sql_error")
  )
  expect_true(DBI::dbIsValid(res))
  expect_identical(DBI::dbFetch(res), data.frame(a = 1L))

  # One that runs closes it, with a warning, and is open itself.
  expect_warning(res2 <- DBI::dbSendQuery(d, "SELECT 2 AS a"))
  expect_false(DBI::dbIsValid(res))
  expect_true(DBI::dbIsValid(res2))
  expect_identical(DBI::dbFetch(res2), data.frame(a = 1L))
})

test_that("dbConnect() with `con` refuses a url or parameters it would ignore (#144)", {
  skip_if_not_installed("DBI")
  fake <- local_fake_spark()
  con <- fake_connect()
  sent <- length(fake$methods)
  for (args in list(list(token = "x"), list(deadline = 5), list("sc://other.invalid"), list(url = "sc://other.invalid"))) {
    expect_error(
      do.call(DBI::dbConnect, c(list(spark_driver()), args, list(con = con))),
      class = "zuspark_error"
    )
  }
  expect_identical(length(fake$methods), sent)
  # `con` alone wraps the connection.
  expect_identical(DBI::dbConnect(spark_driver(), con = con)@con, con)
  close_connection(con)
})

test_that("the driver's client.version is the protocol's Spark version as the connection writes it (#156)", {
  skip_if_not_installed("DBI")
  version <- DBI::dbGetInfo(spark_driver())$client.version
  expect_identical(version, sub("^v", "", zuspark_info()$spark))
  expect_match(version, "^[0-9]+\\.[0-9]+\\.[0-9]+$")
  # The client type the server logs says the same.
  expect_match(client_type("x"), paste0(" spark/", version, " "), fixed = TRUE)
})

test_that("writing warns above zuspark.write_warn_rows rows, straddled at the option and the default (#122)", {
  skip_if_not_installed("DBI")
  warns <- function(n) {
    w <- NULL
    withCallingHandlers(
      dbi_write_value(data.frame(x = seq_len(n)), FALSE),
      warning = function(cnd) {
        w <<- cnd
        invokeRestart("muffleWarning")
      }
    )
    w
  }
  check <- function(limit) {
    expect_null(warns(limit - 1L), label = paste(limit - 1L))
    expect_null(warns(limit), label = paste(limit))
    w <- warns(limit + 1L)
    expect_s3_class(w, c("zuspark_write_warning", "zuspark_warning", "warning", "condition"), exact = TRUE)
    expect_identical(w$rows, limit + 1L)
  }
  withr::with_options(list(zuspark.write_warn_rows = 3), check(3L))
  withr::with_options(list(zuspark.write_warn_rows = NULL), check(10000L))
})
