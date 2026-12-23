# Every condition zuspark raises inherits from zuspark_error (design §8).
# Fields given in `...` become fields of the condition; `parent` keeps the
# condition from a lower layer, such as zugrpc's.

zuspark_abort <- function(class, message, ..., parent = NULL, call = NULL) {
  cnd <- errorCondition(
    message,
    ...,
    parent = parent,
    # unique(): zuspark_abort("zuspark_error", ...) is one class, not two
    # (#156).
    class = unique(c(class, "zuspark_error")),
    call = call
  )
  stop(cnd)
}

# A warning of zuspark's own: `class`, then zuspark_warning, so that a
# caller can muffle or test it by class (#122).
zuspark_warn <- function(class, message, ...) {
  cnd <- warningCondition(
    message,
    ...,
    class = unique(c(class, "zuspark_warning")),
    call = NULL
  )
  warning(cnd)
}
