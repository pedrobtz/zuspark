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

# A count as all its digits: format() would write 1e+05, and follow
# `OutDec`, `scipen` and `digits` (#142).
count_text <- function(x) {
  sprintf("%.0f", x)
}

# A single string, number or logical as the text Spark reads: logicals as
# "true"/"false", numbers in full (100000, not as.character()'s "1e+05")
# and exactly, whatever OutDec or digits say (#104).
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
    return(number_text(v))
  }
  if (is.character(v)) {
    return(as.character(unclass(v)))
  }
  NULL
}

# Text as UTF-8, for a request or for SQL that is built with paste() and
# gsub(): those translate a latin1 string to the native encoding, which
# outside a UTF-8 locale writes \xe9 as "<e9>" (#133). Strings marked
# latin1 or UTF-8 convert exactly; native ones are converted from the
# locale's encoding, and refused when it can't read them, as non-ASCII
# bytes in the C locale, rather than escaped. `class` and `part` are those
# of the error.
utf8_text <- function(x, what, class = "zuspark_error", part = NULL) {
  enc <- Encoding(x)
  native <- enc == "unknown" &
    !is.na(x) &
    grepl("[\\x80-\\xff]", x, perl = TRUE, useBytes = TRUE)
  out <- enc2utf8(x)
  if (any(native)) {
    out[native] <- iconv(x[native], "", "UTF-8")
    Encoding(out) <- ifelse(native, "UTF-8", Encoding(out))
  }
  if (any(native & is.na(out)) || any(enc == "bytes")) {
    zuspark_abort(
      class,
      sprintf(
        "%s has bytes the native encoding (%s) can't read: mark it with Encoding(), or use a UTF-8 locale.",
        what,
        l10n_info()$codeset %||% "unknown"
      ),
      part = part
    )
  }
  out
}

# Doubles as the shortest plain digits that read back as each: 15, 16 or
# 17 significant digits, never an exponent, and "." whatever OutDec says,
# since sprintf() does not consult it (#104). Whether fewer digits read
# back is decided without reading them back, because as.numeric() rounds
# correctly only where long double is wider than double ("1000000000000000.5"
# reads back 0.125 away on arm64 macOS). sprintf() rounds correctly
# everywhere, so the distance from the value to its rounding to `d` digits
# is read from 20 more of its digits, and the rounding is kept when that is
# under half the gap to the neighbouring double on that side, with a
# margin far wider than the error of the comparison. Non-finite values are
# NA.
number_text <- function(x) {
  vapply(
    as.double(x),
    function(v) {
      if (!is.finite(v)) {
        return(NA_character_)
      }
      if (v == 0) {
        return(sprintf("%.0f", v))
      }
      a <- abs(v)
      e <- floor(log2(a))
      if (2^e > a) {
        e <- e - 1
      }
      if (2^(e + 1) <= a) {
        e <- e + 1
      }
      e <- max(e, -1022)
      # log10 of the gaps to the doubles above and below; below a power of
      # two they are twice as dense.
      gap_up <- (e - 52) * log10(2)
      gap_down <- if (a == 2^e && e > -1022) gap_up - log10(2) else gap_up
      digits <- 17L
      for (d in 15:16) {
        long <- sprintf("%.*e", d + 19L, a)
        k <- as.integer(sub("^.*e", "", long))
        mantissa <- gsub("\\.|e.*$", "", long)
        # How far `a` lies past its truncation to d digits, in units of the
        # d-th digit.
        f <- as.numeric(paste0("0.", substr(mantissa, d + 1L, d + 20L)))
        gap <- if (abs(f - 0.5) < 1e-6) {
          min(gap_up, gap_down)
        } else if (f > 0.5) {
          gap_up
        } else {
          gap_down
        }
        half_gap <- 10^(gap - (k - d + 1)) / 2
        if (min(f, 1 - f) < half_gap * (1 - 1e-9)) {
          digits <- d
          break
        }
      }
      exponent <- as.integer(sub("^.*e", "", sprintf("%.*e", digits - 1L, a)))
      if (exponent > digits - 1L) {
        # An integer with more digits than significant ones: its exact
        # value, which Windows' printf does not give past 17 digits.
        return(paste0(if (v < 0) "-", exact_integer_text(a)))
      }
      text <- sprintf("%.*f", max(0L, digits - 1L - exponent), v)
      if (grepl(".", text, fixed = TRUE)) {
        text <- sub("\\.?0+$", "", text)
      }
      text
    },
    character(1),
    USE.NAMES = FALSE
  )
}

# The exact decimal digits of a double that is a whole number, from its
# bits rather than from printf: `a` is m * 2^k with m below 2^53, whose
# text is exact everywhere, and the digits are doubled k times.
exact_integer_text <- function(a) {
  k <- max(0, floor(log2(a)) - 52)
  m <- a / 2^k
  while (m != floor(m)) {
    k <- k - 1
    m <- a / 2^k
  }
  # Limbs of 9 decimal digits, least significant first, multiplied by at
  # most 2^20 at a time: every product stays below 2^53, so exact.
  limbs <- c(m %% 1e9, m %/% 1e9)
  while (k > 0) {
    step <- min(k, 20)
    k <- k - step
    carry <- 0
    for (j in seq_along(limbs)) {
      d <- limbs[[j]] * 2^step + carry
      limbs[[j]] <- d %% 1e9
      carry <- d %/% 1e9
    }
    while (carry > 0) {
      limbs <- c(limbs, carry %% 1e9)
      carry <- carry %/% 1e9
    }
  }
  while (length(limbs) > 1L && limbs[[length(limbs)]] == 0) {
    limbs <- limbs[-length(limbs)]
  }
  limbs <- rev(limbs)
  paste0(
    sprintf("%.0f", limbs[[1L]]),
    paste(sprintf("%09.0f", limbs[-1L]), collapse = "")
  )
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
  words <- readBin(
    bytes,
    "integer",
    n = 4L * n,
    size = 2L,
    signed = FALSE,
    endian = "little"
  )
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
    if (!any(left)) {
      break
    }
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
