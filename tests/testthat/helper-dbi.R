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
