# DBI and dbplyr against a live server (Stage 11). live.yaml installs DBI,
# dbplyr and dplyr, so these never skip there.

test_that("live: DBI queries, quoting and fetching in chunks", {
  con <- local_live_dbi()
  expect_identical(DBI::dbGetQuery(con, "SELECT id FROM range(3)")$id, c(0, 1, 2))
  tricky <- "it's a \\ back\\slash"
  got <- DBI::dbGetQuery(con, paste("SELECT", DBI::dbQuoteString(con, tricky), "AS s"))$s
  expect_identical(got, tricky)
  odd <- "odd `name`"
  expect_identical(names(DBI::dbGetQuery(con, paste("SELECT 1 AS", DBI::dbQuoteIdentifier(con, odd)))), odd)

  res <- DBI::dbSendQuery(con, "SELECT * FROM range(10)")
  expect_identical(DBI::dbColumnInfo(res)$type, "bigint")
  expect_identical(nrow(DBI::dbFetch(res, 4)), 4L)
  expect_identical(nrow(DBI::dbFetch(res)), 6L)
  expect_true(DBI::dbHasCompleted(res))
  DBI::dbClearResult(res)
})

test_that("live: a data frame round-trips through a temporary table", {
  con <- local_live_dbi()
  df <- data.frame(
    i = 1:3, d = c(1.5, NA, -2), s = c("a", "b'c", NA), b = c(TRUE, FALSE, NA),
    day = as.Date("2026-11-07") + 0:2, stringsAsFactors = FALSE
  )
  DBI::dbWriteTable(con, "zuspark_live_dbi", df, temporary = TRUE, overwrite = TRUE)
  expect_true(DBI::dbExistsTable(con, "zuspark_live_dbi"))
  expect_contains(DBI::dbListTables(con), "zuspark_live_dbi")
  expect_identical(DBI::dbListFields(con, "zuspark_live_dbi"), names(df))
  expect_identical(DBI::dbReadTable(con, "zuspark_live_dbi"), df)
  expect_error(DBI::dbWriteTable(con, "zuspark_live_dbi", df, temporary = TRUE), class = "zuspark_error")
  DBI::dbRemoveTable(con, "zuspark_live_dbi")
  expect_false(DBI::dbExistsTable(con, "zuspark_live_dbi"))
})

test_that("live: dbplyr runs a pipeline on Spark", {
  testthat::skip_if_not_installed("dbplyr")
  testthat::skip_if_not_installed("dplyr")
  con <- local_live_dbi()
  sales <- dplyr::copy_to(con, data.frame(day = rep(1:3, 4), amount = 1:12), "zuspark_live_sales", overwrite = TRUE)
  got <- dplyr::collect(dplyr::arrange(
    dplyr::summarise(
      dplyr::group_by(dplyr::filter(sales, amount > 2), day),
      n = dplyr::n(), total = sum(amount, na.rm = TRUE)
    ),
    day
  ))
  expect_identical(got$day, 1:3)
  expect_identical(got$total, c(21, 24, 30))

  # The work stays on the server: a million rows, seven back.
  counts <- dplyr::collect(dplyr::count(
    dplyr::tbl(con, dbplyr::sql("SELECT id % 7 AS weekday FROM range(1000000)")),
    weekday
  ))
  expect_identical(nrow(counts), 7L)
  expect_identical(sum(counts$n), 1e6)
})

test_that("live: appends go by column name, and permanent tables overwrite", {
  con <- local_live_dbi()
  withr::defer(DBI::dbRemoveTable(con, "zuspark_live_names", fail_if_missing = FALSE))
  DBI::dbRemoveTable(con, "zuspark_live_names", fail_if_missing = FALSE)
  DBI::dbWriteTable(con, "zuspark_live_names", data.frame(first = "Ada", last = "Lovelace"))
  DBI::dbAppendTable(con, "zuspark_live_names", data.frame(last = "Hopper", first = "Grace"))
  got <- DBI::dbReadTable(con, "zuspark_live_names")
  expect_identical(got$last[got$first == "Grace"], "Hopper")
  expect_true(is.na(DBI::dbExecute(con, "INSERT INTO zuspark_live_names VALUES ('Alan', 'Turing')")))

  DBI::dbWriteTable(con, "zuspark_live_names", data.frame(first = "Only", last = "One"), overwrite = TRUE)
  expect_identical(nrow(DBI::dbReadTable(con, "zuspark_live_names")), 1L)
})

test_that("live: a timestamp keeps its instant in a session that is not UTC", {
  con <- local_live_dbi()
  old <- spark_config(con, spark.sql.session.timeZone = "America/Los_Angeles")
  withr::defer(spark_config(con, spark.sql.session.timeZone = old[[1]]))
  t0 <- as.POSIXct("2026-11-07 12:00:00", tz = "UTC")
  DBI::dbWriteTable(con, "zuspark_live_ts", data.frame(t = t0), temporary = TRUE, overwrite = TRUE)
  back <- DBI::dbReadTable(con, "zuspark_live_ts")$t
  expect_equal(as.numeric(back), as.numeric(t0))
})

test_that("live: doubles at the edges, and DECIMAL columns under tbl()", {
  testthat::skip_if_not_installed("dbplyr")
  con <- local_live_dbi()
  d <- c(Inf, -Inf, NaN, NA, 1e-300, 1e300)
  DBI::dbWriteTable(con, "zuspark_live_dbl", data.frame(d = d), temporary = TRUE, overwrite = TRUE)
  back <- DBI::dbReadTable(con, "zuspark_live_dbl")$d
  expect_identical(is.nan(back), is.nan(d))
  expect_identical(back[!is.na(back)], d[!is.na(d)])
  # dbplyr reads the columns with no rows; a DECIMAL must not stop it.
  expect_identical(colnames(dplyr::tbl(con, dbplyr::sql("SELECT CAST(1.5 AS DECIMAL(5,2)) AS d"))), "d")
})

test_that("live: copy_to() overwrites a permanent table", {
  testthat::skip_if_not_installed("dbplyr")
  con <- local_live_dbi()
  withr::defer(DBI::dbRemoveTable(con, "zuspark_live_copy", fail_if_missing = FALSE))
  dplyr::copy_to(con, data.frame(x = 1:3), "zuspark_live_copy", temporary = FALSE, overwrite = TRUE)
  p <- dplyr::copy_to(con, data.frame(x = 4:5), "zuspark_live_copy", temporary = FALSE, overwrite = TRUE)
  expect_identical(sort(dplyr::pull(p, x)), 4:5)
})

# Strings Spark's variable substitution would rewrite (#124), with quotes
# and backslashes around them.
live_awkward_strings <- c(
  "${x}", "price ${amount}", "$${x}", "${env:HOME}", "${system:java.version}",
  "${spark.app.name}", "back\\${x}", "a$b", "it's ${x}", "back\\slash", "C:\\new\\table"
)

test_that("live: `$` survives Spark's variable substitution, and `${` identifiers are refused (#124)", {
  con <- local_live_dbi()
  s <- live_awkward_strings
  df <- data.frame(i = seq_along(s), s = s, stringsAsFactors = FALSE)
  DBI::dbWriteTable(con, "zuspark_live_dollar", df, temporary = TRUE, overwrite = TRUE)
  back <- DBI::dbReadTable(con, "zuspark_live_dollar")
  expect_identical(back$s[order(back$i)], s)

  withr::defer(DBI::dbRemoveTable(con, "zuspark_live_dollar_t", fail_if_missing = FALSE))
  DBI::dbRemoveTable(con, "zuspark_live_dollar_t", fail_if_missing = FALSE)
  DBI::dbWriteTable(con, "zuspark_live_dollar_t", df[0, ])
  DBI::dbAppendTable(con, "zuspark_live_dollar_t", df)
  back <- DBI::dbReadTable(con, "zuspark_live_dollar_t")
  expect_identical(back$s[order(back$i)], s)

  for (x in s) {
    got <- DBI::dbGetQuery(con, paste(
      "SELECT", DBI::dbQuoteString(con, x), "AS a,", DBI::dbQuoteLiteral(con, x), "AS b"
    ))
    expect_identical(got$a, x)
    expect_identical(got$b, x)
  }
  for (name in c("$x", "a$", "{x}")) {
    sql <- paste("SELECT 1 AS", DBI::dbQuoteIdentifier(con, name))
    expect_identical(names(DBI::dbGetQuery(con, sql)), name)
  }
  expect_error(DBI::dbQuoteIdentifier(con, "${spark.app.name}"), class = "zuspark_error")
})

test_that("live: dbplyr's literals are zuspark's, through copy_to(), filter() and %in% (#125)", {
  testthat::skip_if_not_installed("dbplyr")
  testthat::skip_if_not_installed("dplyr")
  con <- local_live_dbi()
  s <- live_awkward_strings
  df <- data.frame(i = seq_along(s), s = s, stringsAsFactors = FALSE)
  copied <- dplyr::copy_to(con, df, "zuspark_live_dbplyr_copy", overwrite = TRUE)
  back <- dplyr::collect(dplyr::arrange(copied, i))
  expect_identical(back$s, s)

  DBI::dbWriteTable(con, "zuspark_live_dbplyr_dbi", df, temporary = TRUE, overwrite = TRUE)
  written <- dplyr::tbl(con, "zuspark_live_dbplyr_dbi")
  for (k in seq_along(s)) {
    x <- s[[k]]
    got <- dplyr::collect(dplyr::filter(written, s == !!x))
    expect_identical(got$i, k)
    expect_identical(got$s, x)
  }
  got <- dplyr::collect(dplyr::arrange(dplyr::filter(written, s %in% !!s), i))
  expect_identical(got$s, s)
})

test_that("live: integer64 values reach Spark as their value, with bit64 not loaded (#126)", {
  con <- local_live_dbi()
  # Made from their bits (helper-dbi.R), so that this needs no bit64.
  hex <- c(
    "0000000000000001", "ffffffffffffffff", "4000000000000000", "7fffffffffffffff",
    "8000000000000001", "0020000000000001", "7ff00000000007a2", "8000000000000000"
  )
  want <- c(
    "1", "-1", "4611686018427387904", "9223372036854775807",
    "-9223372036854775807", "9007199254740993", "9218868437227407266", NA
  )
  df <- data.frame(i = seq_along(hex))
  df$v <- integer64_from_hex(hex)
  DBI::dbWriteTable(con, "zuspark_live_int64", df, temporary = TRUE, overwrite = TRUE)
  back <- DBI::dbGetQuery(con, "SELECT CAST(v AS STRING) AS v FROM zuspark_live_int64 ORDER BY i")
  expect_identical(back$v, want)

  lit <- DBI::dbQuoteLiteral(con, integer64_from_hex("4000000000000000"))
  got <- DBI::dbGetQuery(con, paste("SELECT CAST(", lit, "AS STRING) AS v"))$v
  expect_identical(got, "4611686018427387904")

  old <- spark_config(con, zuspark.test.int64 = integer64_from_hex("4000000000000000"))
  withr::defer(do.call(spark_config, c(list(con), as.list(old))))
  expect_identical(spark_config(con, "zuspark.test.int64"), c(zuspark.test.int64 = "4611686018427387904"))
})

test_that("live: raw vectors round-trip as BINARY and POSIXlt as an instant; other lists are refused (#127)", {
  con <- local_live_dbi()
  df <- data.frame(i = 1:3)
  df$b <- list(as.raw(c(0x00, 0xff, 0x10)), NULL, raw())
  t <- as.POSIXct(c("2026-11-07 12:00:00", NA, "1970-01-01 00:00:00"), tz = "UTC")
  df$t <- as.POSIXlt(t, tz = "America/Los_Angeles")
  DBI::dbWriteTable(con, "zuspark_live_bin", df, temporary = TRUE, overwrite = TRUE)
  back <- DBI::dbGetQuery(con, "SELECT * FROM zuspark_live_bin ORDER BY i")
  expect_identical(back$b, df$b)
  expect_equal(as.numeric(back$t), as.numeric(t))

  bad <- data.frame(i = 1:2)
  bad$l <- list(1:3, "a")
  expect_error(DBI::dbWriteTable(con, "zuspark_live_bad", bad, temporary = TRUE), class = "zuspark_error")
  expect_false(DBI::dbExistsTable(con, "zuspark_live_bad"))
})

test_that("live: a matrix column is refused, and an AsIs list of raw is one value per row (#151)", {
  con <- local_live_dbi()
  bad <- data.frame(a = 1:2)
  bad$m <- matrix(1:4, 2)
  expect_error(DBI::dbWriteTable(con, "zuspark_live_matrix", bad, temporary = TRUE), class = "zuspark_error")
  expect_false(DBI::dbExistsTable(con, "zuspark_live_matrix"))

  ok <- data.frame(a = 1:2)
  ok$b <- I(list(as.raw(1), NULL))
  DBI::dbWriteTable(con, "zuspark_live_asis", ok, temporary = TRUE, overwrite = TRUE)
  back <- DBI::dbGetQuery(con, "SELECT * FROM zuspark_live_asis ORDER BY a")
  expect_identical(nrow(back), 2L)
  expect_identical(back$b, list(as.raw(1), NULL))
})

test_that("live: -0 keeps its sign as a DOUBLE, and DECIMAL field.types get exact digits (#143)", {
  con <- local_live_dbi()
  d <- c(-0, 0.1, 0.3, 1 / 3, -2.5)
  df <- data.frame(i = seq_along(d), d = d, x = d)
  DBI::dbWriteTable(
    con, "zuspark_live_zero", df,
    temporary = TRUE, overwrite = TRUE, field.types = c(x = "DECIMAL(38,20)")
  )
  back <- DBI::dbGetQuery(con, "SELECT d, CAST(x AS STRING) AS x FROM zuspark_live_zero ORDER BY i")
  expect_identical(back$d, d)
  expect_identical(1 / back$d[[1]], -Inf)
  expect_identical(back$x[-1], c(
    "0.10000000000000000000", "0.30000000000000000000", "0.33333333333333330000", "-2.50000000000000000000"
  ))
  expect_identical(as.numeric(back$x[[1]]), 0)

  got <- DBI::dbGetQuery(con, paste("SELECT", DBI::dbQuoteLiteral(con, -0), "AS v"))$v
  expect_identical(1 / got, -Inf)
})
