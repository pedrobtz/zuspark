# Helpers and data for test-execute.R, kept out of the test file so that
# devtools::test(shuffle = TRUE) cannot run a test before them.

reattach_sql <- "SELECT id FROM range(1000)"

# The recorded stream of the `sql-query` query (call 5), its decoded
# responses, and the recorded answer to a ReleaseExecute (call 6).
query_messages <- function() {
  read_stream_fixture("sql-query", fixture_calls("sql-query")$stem[[5]])
}
query_responses <- function() decode_stream_fixture("sql-query", 5)
release_answer <- function() {
  read_fixture("sql-query", fixture_calls("sql-query")$stem[[6]], "response")
}

# The query's stream with `n` copies of its first batch in place of its
# batches, each with its own response id and, unless `offsets = FALSE`, its
# running start_offset; the responses before the first batch and after the
# last are kept, so ResultComplete stays last. Returns the encoded
# messages.
batch_copies <- function(n, offsets = TRUE) {
  decoded <- query_responses()
  is_batch <- vapply(decoded, function(r) !is.null(r$arrow_batch), logical(1))
  first <- which(is_batch)[[1L]]
  batch <- decoded[[first]]
  copies <- lapply(seq_len(n) - 1L, function(k) {
    b <- batch
    b$arrow_batch$start_offset <- if (offsets) b$arrow_batch$row_count * k
    b$response_id <- sprintf("%s-%03d", batch$response_id, k)
    encode_response(b, "ExecutePlan")
  })
  recorded <- query_messages()
  c(recorded[seq_len(first - 1L)], copies, recorded[!is_batch & seq_along(recorded) > first])
}

# The messages with every batch edited by `f`, a function of the decoded
# ArrowBatch.
edit_batches <- function(messages, f) {
  for (i in seq_along(messages)) {
    messages <- edit_response(messages, i, function(x) {
      if (!is.null(x$arrow_batch)) x$arrow_batch <- f(x$arrow_batch)
      x
    })
  }
  messages
}

# As Spark 3.5 sends batches: without start_offset.
without_offsets <- function(messages) {
  edit_batches(messages, function(b) {
    b$start_offset <- NULL
    b
  })
}

# A result of exactly `k` responses before ResultComplete, each a copy of
# the query's first batch with its own response id and running offset.
# Returns the encoded messages, ResultComplete last, and the ids.
complete_after <- function(k) {
  decoded <- query_responses()
  batch <- decoded[[which_response(query_messages(), "arrow_batch")]]
  ids <- sprintf("r%03d", seq_len(k))
  copies <- lapply(seq_len(k), function(i) {
    b <- batch
    b$arrow_batch$start_offset <- b$arrow_batch$row_count * (i - 1L)
    b$response_id <- ids[[i]]
    encode_response(b, "ExecutePlan")
  })
  complete <- query_messages()[which_response(query_messages(), "result_complete")]
  list(messages = c(copies, complete), ids = ids)
}

# Replaces the connection's transport with a scripted server for the
# query's execution. `streams` answers the ExecutePlan and ReattachExecute
# calls in order: each element is a list of messages (raw vectors, or
# conditions signalled when the stream reaches them), or a condition
# raised when the stream is opened. `releases` answers the ReleaseExecute
# calls in order, an element being NULL for the recorded answer, a raw
# vector, or a function of the recorded bytes that may signal instead.
# Interrupt is answered with the operation it names. Returns an
# environment of `methods`, `requests` (decoded, enums as names),
# `deadlines` (what the transport was given, NULL for none) and
# `cancelled`, the number of cancel() calls on its streams.
script_execution <- function(con, streams, releases = list()) {
  state <- new.env(parent = emptyenv())
  state$methods <- character()
  state$requests <- list()
  state$deadlines <- list()
  state$cancelled <- 0L
  streamed <- 0L
  released <- 0L
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    state$methods <- c(state$methods, method)
    request <- zuproto::proto_decode(bytes, request_types[[method]], spark_pool(), enums = "character")
    state$requests[[length(state$requests) + 1L]] <- request
    state$deadlines[length(state$deadlines) + 1L] <- list(deadline)
    switch(method,
      ExecutePlan = ,
      ReattachExecute = {
        streamed <<- streamed + 1L
        if (streamed > length(streams)) {
          stop(replay_mismatch(sprintf("The script has %d streams; stream %d was %s.", length(streams), streamed, method), method))
        }
        script <- streams[[streamed]]
        if (inherits(script, "condition")) stop(script)
        s <- replay_stream(script)
        s$cancel <- function() state$cancelled <- state$cancelled + 1L
        s
      },
      ReleaseExecute = {
        released <<- released + 1L
        answer <- if (released <= length(releases)) releases[[released]]
        if (is.function(answer)) answer(release_answer()) else answer %||% release_answer()
      },
      Interrupt = interrupt_response(con, request$operation_id),
      stop(replay_mismatch(sprintf("The script has no answer for %s.", method), method))
    )
  }
  state
}

# The ReleaseExecute requests a script received, as "until <id>" or "all".
sent_releases <- function(state) {
  releases <- state$requests[state$methods == "ReleaseExecute"]
  vapply(releases, function(r) {
    if (!is.null(r$release_all)) "all" else paste("until", r$release_until$response_id)
  }, character(1))
}

# R's own interrupt, and zugrpc's, as a fake stream signals them.
r_interrupt <- function() structure(class = c("interrupt", "condition"), list(message = "", call = NULL))
grpc_interrupt <- function() {
  structure(
    class = c("zugrpc_error_interrupt", "zugrpc_error", "error", "condition"),
    list(message = "The call was interrupted.", call = NULL, grpc_status = "CANCELLED")
  )
}
