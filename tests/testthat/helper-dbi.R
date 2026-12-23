# integer64 values as bit64 holds them, the 64-bit pattern in a double's
# bytes, made from hexadecimal (most significant byte first) so that bit64
# is never loaded: loading it would change how zuarrow converts BIGINT for
# every later test (#126).
integer64_from_hex <- function(hex) {
  bytes <- lapply(hex, function(h) {
    rev(as.raw(strtoi(substring(h, seq(1, 15, 2), seq(2, 16, 2)), 16L)))
  })
  x <- readBin(unlist(bytes), "double", n = length(hex), size = 8L, endian = "little")
  structure(x, class = "integer64")
}

# Spark substitutes ${name}, ${env:NAME} and ${system:name} in the text of
# a statement before parsing it (spark.sql.variable.substitute, on by
# default), even inside a string literal: an unset name becomes "". A `$`
# in a string literal is written as \u0024, which the parser turns back
# into `$` after substitution has run; identifiers take no escapes, so a
# `${` in one is refused.
dollar_strings <- c(
  "${x}", "price ${amount}", "$${x}", "${env:HOME}", "${system:java.version}",
  "${spark.app.name}", "a$b", "$", "back\\${x}", "it's ${x}"
)

int64_cases <- c(
  "0000000000000001" = "1", "ffffffffffffffff" = "-1", "4000000000000000" = "4611686018427387904",
  "7fffffffffffffff" = "9223372036854775807", "8000000000000001" = "-9223372036854775807",
  "0000000000000000" = "0", "00000000ffffffff" = "4294967295", "0000000100000000" = "4294967296",
  "0020000000000001" = "9007199254740993", "ffdfffffffffffff" = "-9007199254740993",
  # The bits of a NaN and of R's NA_real_: is.na() on the double is TRUE.
  "7ff0000000000001" = "9218868437227405313", "7ff00000000007a2" = "9218868437227407266",
  # bit64's NA_integer64_.
  "8000000000000000" = NA
)

# The number inside one literal, such as "-0D" from "CAST(-0D AS DOUBLE)".
literal_number <- function(literal) {
  sub(" AS .*$", "", sub("^CAST\\(", "", literal))
}

# -0, made at run time: once the JIT compiles a function, a literal -0 in
# it can share the constant pool's slot for 0, since identical(-0, 0).
minus_zero <- function() as.numeric("-0")

# Every kind of value DBI writes, and the literal text it must become.
literal_matrix <- function() {
  t <- as.POSIXct(c("2026-11-07 12:00:00", NA), tz = "UTC") + c(0.5, 0)
  list(
    list(
      c("a", "it's", "back\\slash", "${x}", NA, "a much longer string than the others"),
      c(
        "'a'", "'it\\'s'", "'back\\\\slash'", "'\\u0024{x}'", "NULL", "'a much longer string than the others'"
      ),
      "STRING"
    ),
    list(factor(c("b", "a", NA)), c("'b'", "'a'", "NULL"), "STRING"),
    list(
      c(minus_zero(), 0.1, 1234567.891, 100000, double_from_hex("01a56e1fc2f8f359"), NA, NaN, Inf, -Inf),
      c(
        "-0D", "0.10000000000000001D", "1234567.8910000001D", "100000D", "1e-300D",
        "NULL", "'NaN'", "'Infinity'", "'-Infinity'"
      ),
      "DOUBLE"
    ),
    list(c(12345678L, -1L, NA), c("12345678", "-1", "NULL"), "INT"),
    list(c(TRUE, FALSE, NA), c("TRUE", "FALSE", "NULL"), "BOOLEAN"),
    list(as.Date(c("2026-11-07", NA)), c("'2026-11-07'", "NULL"), "DATE"),
    list(t, c("timestamp_micros(1794052800500000)", "NULL"), "TIMESTAMP"),
    list(as.POSIXlt(t, tz = "Asia/Kolkata"), c("timestamp_micros(1794052800500000)", "NULL"), "TIMESTAMP"),
    list(integer64_from_hex(c("4000000000000000", "8000000000000000")), c("4611686018427387904", "NULL"), "BIGINT"),
    list(list(as.raw(c(0xca, 0xfe)), NULL), c("X'cafe'", "NULL"), "BINARY")
  )
}

check_literal_matrix <- function() {
  for (case in literal_matrix()) {
    expect_identical(spark_data_type(case[[1]]), case[[3]])
    expect_identical(spark_literals(case[[1]]), sprintf("CAST(%s AS %s)", case[[2]], case[[3]]))
  }
  expect_identical(
    spark_literals(c(0.1, 1 / 3, 12345678.9), "DECIMAL(38,20)"),
    sprintf("CAST(%s AS DECIMAL(38,20))", c("0.1", "0.3333333333333333", "12345678.9"))
  )
  df <- data.frame(s = c("a", "it's a longer one"), d = c(minus_zero(), 12345678.9), stringsAsFactors = FALSE)
  df$t <- as.POSIXlt(as.POSIXct(c("2026-11-07 12:00:00", "1970-01-01 00:00:00"), tz = "UTC"))
  expect_identical(
    spark_values_select(df, types = c(d = "DECIMAL(10,1)")),
    paste0(
      "SELECT * FROM VALUES ",
      "(CAST('a' AS STRING), CAST(-0 AS DECIMAL(10,1)), CAST(timestamp_micros(1794052800000000) AS TIMESTAMP)), ",
      "(CAST('it\\'s a longer one' AS STRING), CAST(12345678.9 AS DECIMAL(10,1)), CAST(timestamp_micros(0) AS TIMESTAMP)) ",
      "AS t(`s`, `d`, `t`)"
    )
  )
}

# Strings Spark's variable substitution would rewrite (#124), with quotes
# and backslashes around them, for test-live-dbi.R.
live_awkward_strings <- c(
  "${x}", "price ${amount}", "$${x}", "${env:HOME}", "${system:java.version}",
  "${spark.app.name}", "back\\${x}", "a$b", "it's ${x}", "back\\slash", "C:\\new\\table"
)
