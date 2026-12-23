# Base R gained %||% in 4.4.0; zuspark supports 4.1.
`%||%` <- function(x, y) if (is.null(x)) y else x

# A single string that is not NA, and, unless `empty_ok`, not empty (or
# only blanks).
is_string <- function(x, empty_ok = FALSE) {
  is.character(x) &&
    length(x) == 1L &&
    !is.na(x) &&
    (empty_ok || nzchar(trimws(x)))
}

# A single string, number or logical as the text Spark reads: logicals as
# "true"/"false", numbers in full (100000, not as.character()'s "1e+05").
# NULL for anything else, NA and non-finite numbers included.
scalar_text <- function(v) {
  if (inherits(v, "integer64") && length(v) == 1L) {
    text <- integer64_text(v)
    return(if (is.na(text)) NULL else text)
  }
  if (length(v) != 1L || is.na(v)) {
    return(NULL)
  }
  if (is.logical(v)) {
    return(if (v) "true" else "false")
  }
  if (is.numeric(v)) {
    if (!is.finite(v)) {
      return(NULL)
    }
    return(format(v, scientific = FALSE, digits = 15, trim = TRUE))
  }
  if (is.character(v)) {
    return(as.character(unclass(v)))
  }
  NULL
}

# bit64's integer64 as decimal text, read from the bits themselves:
# as.character() and format() dispatch to bit64 only while its namespace is
# loaded, and otherwise format the double that holds the bits (#126). The
# 64 bits are taken as four 16-bit digits, most significant first, and
# divided by 10 until nothing is left. bit64's NA is the pattern of
# -2^63.
integer64_text <- function(x) {
  n <- length(x)
  if (!n) {
    return(character())
  }
  bytes <- writeBin(as.double(unclass(x)), raw(), size = 8L, endian = "little")
  words <- readBin(bytes, "integer", n = 4L * n, size = 2L, signed = FALSE, endian = "little")
  words <- matrix(words, nrow = n, byrow = TRUE)[, 4:1, drop = FALSE]
  negative <- words[, 1L] >= 32768
  missing <- words[, 1L] == 32768 & rowSums(words[, 2:4, drop = FALSE]) == 0
  # Two's complement: the magnitude of a negative is its bits inverted,
  # plus one.
  if (any(negative)) {
    neg <- 65535 - words[negative, , drop = FALSE]
    carry <- 1
    for (j in 4:1) {
      sum <- neg[, j] + carry
      neg[, j] <- sum %% 65536
      carry <- sum %/% 65536
    }
    words[negative, ] <- neg
  }
  text <- character(n)
  repeat {
    left <- rowSums(words) > 0
    if (!any(left)) break
    rest <- numeric(n)
    for (j in 1:4) {
      value <- rest * 65536 + words[, j]
      words[, j] <- value %/% 10
      rest <- value %% 10
    }
    text[left] <- paste0(as.character(0:9)[rest[left] + 1], text[left])
  }
  text[!nzchar(text)] <- "0"
  text[negative] <- paste0("-", text[negative])
  text[missing] <- NA_character_
  text
}
