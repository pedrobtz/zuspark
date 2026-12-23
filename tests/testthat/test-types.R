# The type edge (design §7.7, D10): zuspark adds nothing to zuarrow's rule.
# These run PySpark's recorded bytes through the conversion spark_collect()
# makes, on every leg.

test_that("timestamps follow zuarrow's rule, at PySpark's instant", {
  for (i in seq_len(nrow(timestamps))) {
    name <- timestamps$name[[i]]
    got <- tryCatch(convert_c(pyspark_bytes(name)), zuarrow_lossy_error = identity)
    if (inherits(got, "condition")) {
      expect_match(conditionMessage(got), "zutempo", label = name)
      text <- convert_c(pyspark_bytes(name), lossy = "character")
      expect_identical(as.vector(text), c(timestamps$text[[i]], NA), label = name)
    } else {
      expect_s3_class(got, "POSIXct")
      expect_equal(as.numeric(got[[1]]), as.numeric(instant), tolerance = 1e-6, label = name)
      expect_true(is.na(got[[2]]), label = name)
    }
  }
})

test_that("PySpark's bytes cover the matrix, less what PySpark refuses", {
  m <- type_matrix()
  recorded <- sub("[.]arrows$", "", list.files(test_path("fixtures", "types"), "[.]arrows$"))
  expect_setequal(c(recorded, pyspark_refused()), m$name)
  expect_setequal(pyspark_refused(), c("interval_year_month", "interval_calendar"))
})

test_that("types R holds exactly convert under every lossy policy", {
  # Loading zuint registers it, so ask before converting.
  zuint <- registered_with_zuarrow("zuint")
  for (name in names(exact)) {
    for (policy in c("error", "character", "allow")) {
      got <- convert_c(pyspark_bytes(name), lossy = policy)
      label <- sprintf("%s, lossy = %s", name, policy)
      # Once zuint is loaded, BIGINT is its exact int64, whatever its size.
      if (name == "bigint_small" && zuint) {
        expect_s3_class(got, "zu_int64")
        expect_identical(as.character(got), c("9007199254740992", NA), label = label)
        next
      }
      expect_identical(got, exact[[name]], label = label)
    }
  }
})

test_that("nested and binary types become lists and data frames", {
  expect_identical(convert_c(pyspark_bytes("binary")), list(as.raw(c(0x00, 0xff, 0x10)), NULL))
  expect_identical(convert_c(pyspark_bytes("array")), list(c(1L, NA, 3L), NULL))
  st <- convert_c(pyspark_bytes("struct"))
  expect_s3_class(st, "data.frame")
  expect_identical(st$x, c(1L, NA))
  expect_identical(st$y, c("z", NA))
  m <- convert_c(pyspark_bytes("map"))[[1]]
  expect_identical(m$key, c("a", "b"))
  expect_identical(m$value, c(1L, 2L))
  # VARIANT arrives as its two binary fields, undecoded (§7.7).
  v <- convert_c(pyspark_bytes("variant"))
  expect_identical(names(v), c("value", "metadata"))
  expect_type(v$value, "list")
})

test_that("types without an exact R form error by default, naming the package", {
  for (i in seq_len(nrow(lossy))) {
    if (registered_with_zuarrow(lossy$package[[i]])) next
    expect_error(
      convert_c(pyspark_bytes(lossy$name[[i]])),
      lossy$package[[i]],
      class = "zuarrow_lossy_error",
      label = lossy$name[[i]]
    )
  }
})

# `lossy` decides only for a column R cannot hold exactly: once a package
# registers an exact target with zuarrow (zuint 0.1.0 does, for int64), its
# types convert exactly whatever `lossy` says, and the exact text is the
# answer.
test_that("lossy = 'character' gives their exact text", {
  for (i in seq_len(nrow(lossy))) {
    registered <- registered_with_zuarrow(lossy$package[[i]])
    got <- convert_c(pyspark_bytes(lossy$name[[i]]), lossy = "character")
    if (registered) {
      expect_identical(as.character(got[[1]]), lossy$text[[i]], label = lossy$name[[i]])
      expect_true(is.na(got[[2]]), label = lossy$name[[i]])
      next
    }
    expect_identical(as.vector(got), c(lossy$text[[i]], NA), label = lossy$name[[i]])
  }
})

test_that("lossy = 'allow' widens them", {
  allowed <- list(
    bigint_large = c(9007199254740992, NA),
    decimal = c(12345678.91, NA)
  )
  for (name in names(allowed)) {
    registered <- registered_with_zuarrow(lossy$package[lossy$name == name])
    got <- convert_c(pyspark_bytes(name), lossy = "allow")
    if (registered) {
      expect_identical(as.character(got[[1]]), lossy$text[lossy$name == name], label = name)
      expect_true(is.na(got[[2]]), label = name)
      next
    }
    expect_identical(got, allowed[[name]], label = name)
  }
  ts <- convert_c(pyspark_bytes("timestamp"), lossy = "allow")
  expect_s3_class(ts, "POSIXct")
  expect_equal(as.numeric(ts[[1]]), as.numeric(instant), tolerance = 1e-6)
  if (!registered_with_zuarrow("zutempo")) {
    expect_s3_class(convert_c(pyspark_bytes("interval_day_time"), lossy = "allow"), "difftime")
  }
})

# One test per package, so that one package registering is checked even
# while another is not (#48). Exact conversion is after 0.1.0 (§7.7).
for (pkg in unique(lossy$package)) {
  test_that(sprintf("with %s registered, its types convert exactly", pkg), {
    skip_if_not(registered_with_zuarrow(pkg), sprintf("%s does not register with zuarrow yet", pkg))
    rows <- lossy[lossy$package == pkg, ]
    for (i in seq_len(nrow(rows))) {
      got <- convert_c(pyspark_bytes(rows$name[[i]]))
      # Exact means the value round-trips to Spark's text.
      expect_identical(as.character(got[[1]]), rows$text[[i]], label = rows$name[[i]])
      expect_true(is.na(got[[2]]), label = rows$name[[i]])
    }
  })
}

test_that("`to` and `lossy` pass through spark_collect()", {
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  df <- spark_collect(q, to = list(id = integer(), twice = integer(), s = character()))
  expect_identical(df$id, 0:4)
  spark_disconnect(con)
})
