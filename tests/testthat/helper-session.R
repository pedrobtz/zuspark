# Helpers for the connection tests in test-session.R and test-url.R, kept
# out of the test files so that devtools::test(shuffle = TRUE) cannot run
# a test before them.

# What zugrpc puts on each call: the channel's headers, then what its
# credentials provide.
sent_metadata <- function(ch) {
  if (is.null(ch$credentials)) {
    return(ch$headers)
  }
  c(ch$headers, zugrpc:::credentials_metadata(ch$credentials, "/m"))
}

# Connects through the `connect` replay and returns the connection and the
# zugrpc channel it made, both closed when the calling test ends.
connect_channel <- function(url, ..., env = parent.frame()) {
  local_replay("connect", env = env)
  con <- replay_connect("connect", url = url, ..., env = env)
  list(con = con, ch = connection_channel(con))
}

# The condition an expression raises, or NULL.
condition_of <- function(expr) {
  tryCatch({
    force(expr)
    NULL
  }, error = identity)
}
