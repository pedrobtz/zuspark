# The corpus of #110, kept out of test-url.R so that
# devtools::test(shuffle = TRUE) cannot run a test before it:
# fixtures/url/pyspark-urls.csv holds what PySpark's DefaultChannelBuilder
# 4.2.1 makes of each string, recorded by tools/pyspark-urls.py, every text
# field percent-encoded.

pyspark_urls <- function() {
  rows <- utils::read.csv(
    test_path("fixtures", "url", "pyspark-urls.csv"),
    colClasses = "character", na.strings = "NA"
  )
  for (col in c("url", "error", "host", "token", "user_id", "session_id")) {
    rows[[col]] <- corpus_decode(rows[[col]])
  }
  rows
}

corpus_decode <- function(x) {
  out <- vapply(x, function(v) if (is.na(v)) NA_character_ else utils::URLdecode(v), "", USE.NAMES = FALSE)
  Encoding(out) <- "UTF-8"
  out
}

# PySpark's metadata, as a named character vector.
corpus_metadata <- function(text) {
  pairs <- if (nzchar(text)) strsplit(text, "&", fixed = TRUE)[[1L]] else character()
  stats::setNames(
    corpus_decode(sub("^[^=]*=", "", pairs)),
    corpus_decode(sub("=.*$", "", pairs))
  )
}

# What spark_connect() checks before it makes the channel.
zuspark_reads <- function(url) {
  u <- parse_spark_url(url)
  connection_metadata(u)
  client_type(u$user_agent)
  u
}

# Where zuspark refuses what PySpark takes, on purpose: the parts of the
# string are matched by `pattern`.
pyspark_url_differences <- data.frame(
  pattern = c(
    "^sc://(\\[fe80::1%25eth0\\]|b\u00fccher\\.example|h!x|h%41|h;a=1)(:|$)",
    ";=v$",
    "session_id=(0b3e1c3a8a0b4e0b|urn:uuid:|\\{)",
    ";token=$",
    ";token=(%20a|%C3%A9|a%0A)$",
    ";x%41=1$",
    ";x-a=1;X-A=2$",
    ";x-a=(%00|%zz|a%2)$",
    ";x-a=%E9$",
    "^sc://(h|\\[::1\\]):0/?$",
    ";user_id=$"
  ),
  part = c(
    "host", "parameter", "session_id", "token", "token", "headers", "headers",
    "parameter", "parameter", "port", "user_id"
  ),
  why = c(
    "zugrpc takes a host of letters, digits, '.', '_' and '-', or IPv6 without a zone id (#103)",
    "no header can have an empty name (#129)",
    "a session id is a UUID in its hyphenated form, which the server reads; uuid.UUID() takes others",
    "an empty token would still send an authorization header (#31)",
    "zugrpc sends a token of printable ASCII; a space at either end would be trimmed (#103)",
    "zugrpc takes header names of letters, digits, '_', '.' and '-' (#103)",
    "gRPC names are case-insensitive, and zugrpc refuses a repeat (#103)",
    "an invalid percent-escape or %00 would change the value (#31)",
    "a percent-escape must be UTF-8, which unquote() replaces with U+FFFD (#133)",
    "nothing listens on port 0, and zugrpc refuses it (#119)",
    "an empty user id is refused in the string as the `user_id` argument refuses it (#144)"
  ),
  stringsAsFactors = FALSE
)
