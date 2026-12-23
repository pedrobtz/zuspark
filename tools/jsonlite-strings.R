# Records how jsonlite reads a corpus of JSON arrays and objects of strings
# (#109): tests/testthat/test-errors.R compares parse_json_strings(),
# zuspark's own reader of the JSON in Spark's ErrorInfo metadata, with each
# case. jsonlite is not a dependency of zuspark (design §8: a small parser,
# so that no JSON package is needed), so its answers are recorded here
# rather than computed in the suite. Run from the package root, with
# jsonlite installed:
#
#   Rscript tools/jsonlite-strings.R \
#     > tests/testthat/fixtures/json/jsonlite-strings.csv
#
# One row per value jsonlite gives, `unlist(fromJSON(json, simplifyVector
# = FALSE))`, in order, with its name for an object; a case with no values
# has one row with `i` 0. Every text field is percent-encoded but for
# letters, digits, space and `-_.~[]{}:,`, so that any character survives
# the CSV, and `%` alone is "none" (an array's names, an empty case). The
# corpus leaves out what jsonlite and R cannot agree on: a
# \u0000, which an R string cannot hold, and a lone surrogate, which
# jsonlite writes as invalid UTF-8.

set.seed(20261223)

safe <- c(48:57, 65:90, 97:122, utf8ToInt(" -_.~[]{}:,"))
pct <- function(x) {
  vapply(x, function(s) {
    if (is.na(s)) {
      return("%")
    }
    bytes <- as.integer(charToRaw(enc2utf8(s)))
    kept <- vapply(bytes, function(b) rawToChar(as.raw(b)), "")
    paste(ifelse(bytes %in% safe, kept, sprintf("%%%02X", bytes)), collapse = "")
  }, "", USE.NAMES = FALSE)
}

hex4 <- function(code) sprintf("\\u%04x", code)
upper4 <- function(code) sprintf("\\u%04X", code)
surrogates <- function(code) {
  code <- code - 0x10000
  c(0xD800 + code %/% 0x400, 0xDC00 + code %% 0x400)
}

# One piece of a JSON string, as written in the JSON text.
random_piece <- function() {
  switch(
    sample(7L, 1L),
    # Printable ASCII, written as itself.
    intToUtf8(sample(setdiff(32:126, c(34L, 92L)), 1L)),
    # A two-character escape.
    sample(c("\\\"", "\\\\", "\\/", "\\b", "\\f", "\\n", "\\r", "\\t"), 1L),
    # A control character, or any BMP code point, as \uXXXX in either case.
    (if (runif(1) < 0.5) hex4 else upper4)(sample(c(1:31, 32:0xD7FF, 0xE000:0xFFFD), 1L)),
    # A code point beyond the BMP as a surrogate pair.
    paste(hex4(surrogates(sample(0x10000:0x10FFFF, 1L))), collapse = ""),
    # A non-ASCII code point written as itself, in the BMP or beyond.
    intToUtf8(sample(c(0x80:0xD7FF, 0xE000:0xFFFD), 1L)),
    intToUtf8(sample(0x10000:0x10FFFF, 1L)),
    # Nothing: empty strings are common.
    ""
  )
}
random_string <- function() {
  paste0("\"", paste(replicate(sample(0:8, 1L), random_piece()), collapse = ""), "\"")
}
random_ws <- function() {
  if (runif(1) < 0.6) "" else paste(sample(c(" ", "\t", "\n", "\r"), sample(3L, 1L), replace = TRUE), collapse = "")
}
random_json <- function() {
  n <- sample(0:6, 1L)
  if (runif(1) < 0.5) {
    items <- replicate(n, paste0(random_ws(), random_string(), random_ws()))
    paste0(random_ws(), "[", paste(items, collapse = ","), if (!n) random_ws(), "]", random_ws())
  } else {
    # Keys from a small pool, so that some repeat.
    pool <- c("\"a\"", "\"b\"", "\"\"", "\"error\"", random_string(), random_string())
    items <- replicate(n, paste0(random_ws(), sample(pool, 1L), random_ws(), ":", random_ws(), random_string(), random_ws()))
    paste0(random_ws(), "{", paste(items, collapse = ","), if (!n) random_ws(), "}", random_ws())
  }
}

fixed <- c(
  "[]", "{}", " [ ] ", "\t{\n}\r", "[\"\"]", "{\"\":\"\"}", "{\"\":\"v\"}",
  "[\"a\",\"b\"]", "{\"k\":\"v\",\"x\":\"\"}", "{\"a\":\"1\",\"a\":\"2\"}",
  "{\"a\":\"1\",\"b\":\"2\",\"a\":\"3\"}",
  "[\"\\\"\",\"\\\\\",\"\\/\",\"\\b\",\"\\f\",\"\\n\",\"\\r\",\"\\t\"]",
  "{\"\\b\":\"\\f\",\"\\f\":\"\\b\"}",
  "[\"say \\\"hi\\\"\\n\"]", "[\"a\\/b\"]", "[\"\\u00e9\",\"\\u00E9\",\"\u00e9\"]",
  "[\"\\u20ac\",\"\u20ac\"]", "[\"\\ud83d\\ude00\",\"\\uD83D\\uDE00\",\"\U0001F600\"]",
  "[\"\\u0001\\u001f\\u007f\"]", "[\"\\uffff\",\"\\ufffd\"]", "[\"\\udbff\\udfff\"]",
  "{ \"relationName\" : \"`no_such_table`\" }",
  "{\"error\":\"'SELEC'\",\"hint\":\"\"}",
  "[\"org.apache.spark.sql.catalyst.ExtendedAnalysisException\",\"org.apache.spark.sql.AnalysisException\"]",
  "[\"]\",\"[\",\"}\",\"{\",\":\",\",\"]", "{\"{\":\"}\",\"[\":\"]\"}",
  "[ \"a\" , \"b\" , \"c\" ]", "[\n\"a\"\t,\r\"b\"]",
  paste0("[", paste(rep("\"x\"", 40), collapse = ","), "]")
)
corpus <- c(fixed, replicate(400L, random_json()))
corpus <- unique(corpus)

rows <- list()
for (k in seq_along(corpus)) {
  json <- corpus[[k]]
  parsed <- jsonlite::fromJSON(json, simplifyVector = FALSE)
  values <- unlist(parsed)
  kind <- if (startsWith(trimws(json), "{")) "object" else "array"
  if (is.null(values)) {
    rows[[k]] <- data.frame(case = k, json = pct(json), kind = kind, i = 0L, name = "%", value = "%")
  } else {
    rows[[k]] <- data.frame(
      case = k,
      json = pct(json),
      kind = kind,
      i = seq_along(values),
      name = if (kind == "object") pct(names(values)) else "%",
      value = pct(unname(values))
    )
  }
}
out <- do.call(rbind, rows)
out$jsonlite <- as.character(utils::packageVersion("jsonlite"))
utils::write.csv(out, stdout(), row.names = FALSE)
