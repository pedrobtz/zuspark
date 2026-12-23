# fixtures/json/jsonlite-strings.csv holds what jsonlite makes of a corpus
# of JSON arrays and objects of strings, recorded by
# tools/jsonlite-strings.R (#109): one row per value, every text field
# percent-encoded, `%` alone for none. jsonlite is not a dependency, so
# its answers are recorded rather than computed here.
json_corpus <- function() {
  rows <- utils::read.csv(
    test_path("fixtures", "json", "jsonlite-strings.csv"),
    colClasses = "character",
    na.strings = character()
  )
  decode <- function(x) {
    vapply(x, function(v) {
      if (identical(v, "%")) {
        return(NA_character_)
      }
      out <- utils::URLdecode(v)
      Encoding(out) <- "UTF-8"
      out
    }, "", USE.NAMES = FALSE)
  }
  lapply(split(rows, as.integer(rows$case)), function(r) {
    values <- if (identical(r$i[[1L]], "0")) character() else decode(r$value)
    if (identical(r$kind[[1L]], "object") && length(values)) {
      names(values) <- decode(r$name)
    }
    list(json = decode(r$json[[1L]]), expected = values)
  })
}
