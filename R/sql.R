# SQL (design §7.3): the two-step protocol. spark_sql() sends the statement
# as a SqlCommand. A command runs at once and its rows come back in the
# answer; a query comes back as its relation, unexecuted, and each
# spark_collect() or spark_fetch() executes it afresh.

#' Run SQL on the server
#'
#' `spark_sql()` sends a statement to the server. A command (DDL, DML,
#' `SET`, `SHOW`, a SQL script) runs at once, and its rows come back as a
#' data frame. A query (`SELECT`, `WITH`, `VALUES`, ...) comes back as a
#' `zuspark_query`, which holds the server's plan for it and no rows; it
#' runs when `spark_collect()` or `spark_fetch()` asks for them, and runs
#' again on every such call. `spark_execute()` runs a statement for its
#' effect and discards its rows.
#'
#' @inheritParams spark_disconnect
#' @param sql A Spark SQL statement, as a single string.
#'
#' @return `spark_sql()` returns a `zuspark_query` for a query, or a data
#'   frame for a command. `spark_execute()` returns the number of rows the
#'   statement produced, invisibly.
#' @export
#' @examplesIf nzchar(Sys.getenv("SPARK_REMOTE"))
#' con <- spark_connect()
#' q <- spark_sql(con, "SELECT id, id * 2 AS twice FROM range(5)")
#' q
#' spark_collect(q)
#' spark_sql(con, "SHOW DATABASES")
#' spark_disconnect(con)
spark_sql <- function(con, sql) {
  con <- unwrap_con(con)
  check_open(con)
  check_sql(sql)
  relation <- NULL
  keep_relation <- function(response) {
    if (!is.null(response$sql_command_result)) {
      relation <<- response$sql_command_result$relation
    }
  }
  execute_plan(con, sql_command_plan(sql), on_response = keep_relation)
  if (is.null(relation)) {
    zuspark_abort(
      "zuspark_protocol_error",
      "The server answered a SQL command without a SqlCommandResult."
    )
  }
  # Spark 4.2.1's handleSqlCommand answers with one of two relations: a
  # command's rows, already computed, as one Arrow IPC stream, or the
  # query's own relation echoed back unexecuted (design §7.3). Any other
  # kind, or none, is not a plan zuspark knows it can run (#154).
  kind <- setdiff(names(relation), "common")
  if (identical(kind, "local_relation")) {
    return(read_command_rows(relation$local_relation$data))
  }
  if (!identical(kind, "sql")) {
    zuspark_abort(
      "zuspark_protocol_error",
      sprintf(
        "The server answered a SQL command with %s, not a query or a command's rows.",
        if (length(kind)) {
          sprintf("a `%s` relation", paste(kind, collapse = "`, `"))
        } else {
          "an empty relation"
        }
      )
    )
  }
  new_query(con, sql, relation)
}

#' @rdname spark_sql
#' @export
spark_execute <- function(con, sql) {
  con <- unwrap_con(con)
  x <- spark_sql(con, sql)
  if (is.data.frame(x)) {
    return(invisible(nrow(x)))
  }
  rows <- 0
  count_rows <- function(response) {
    if (!is.null(response$arrow_batch)) {
      rows <<- rows + batch_rows(response$arrow_batch)
    }
  }
  execute_plan(con, list(root = x$relation), on_response = count_rows)
  invisible(rows)
}

#' Fetch a query's result
#'
#' `spark_collect()` runs a query and returns its result as one data frame.
#' `spark_fetch()` runs it and returns the result as an Arrow stream, for
#' code that consumes Arrow: 'zuarrow', 'nanoarrow', or `arrow_to_r()` with
#' its own conversion options. Each call runs the query again on the
#' server. `as.data.frame()` on a query is `spark_collect()`.
#'
#' Types reach R as 'zuarrow' converts them. A column R cannot hold
#' exactly, such as a `BIGINT` beyond 2^53 without 'zuint' loaded, is an
#' error by default; `lossy` chooses text or a widened type instead.
#'
#' @param x A `zuspark_query` from [spark_sql()].
#' @param lossy,to Passed to [zuarrow::arrow_to_r()]: what to do with a
#'   column R cannot hold exactly, and prototypes for the columns.
#' @param row.names,optional,... For `as.data.frame()`: not used.
#'
#' @return `spark_collect()` returns a data frame. `spark_fetch()` returns
#'   a 'zuarrow' stream handle, which is a 'nanoarrow' `ArrowArrayStream`.
#' @export
#' @examplesIf nzchar(Sys.getenv("SPARK_REMOTE"))
#' con <- spark_connect()
#' q <- spark_sql(con, "SELECT id FROM range(3)")
#' spark_collect(q)
#' stream <- spark_fetch(q)
#' zuarrow::arrow_to_r(stream)
#' spark_disconnect(con)
spark_collect <- function(x, lossy = "error", to = NULL) {
  check_query(x)
  fetched <- fetch_batches(x)
  df <- arrow_call(zuarrow::arrow_to_r(
    read_batches(fetched$batches),
    to = to,
    lossy = lossy
  ))
  if (nrow(df) != fetched$rows) {
    forget_run(x)
    zuspark_abort(
      "zuspark_protocol_error",
      sprintf(
        "The server counted %s rows, but its batches hold %s.",
        count_text(fetched$rows),
        count_text(nrow(df))
      )
    )
  }
  df
}

#' @rdname spark_collect
#' @export
spark_fetch <- function(x) {
  check_query(x)
  read_batches(fetch_batches(x)$batches)
}

#' @rdname spark_collect
#' @export
as.data.frame.zuspark_query <- function(
  x,
  row.names = NULL,
  optional = FALSE,
  ...,
  lossy = "error",
  to = NULL
) {
  spark_collect(x, lossy = lossy, to = to)
}

#' @export
print.zuspark_query <- function(x, ...) {
  sql <- gsub("\\s+", " ", x$sql)
  if (nchar(sql) > 70L) {
    sql <- paste0(substr(sql, 1L, 67L), "...")
  }
  cat(sprintf("<zuspark_query> %s\n", sql))
  runs <- if (is.null(x$rows)) {
    "not run yet"
  } else {
    sprintf("last run: %s rows", count_text(x$rows))
  }
  cat(sprintf("  on %s (%s)\n", x$con$url, runs))
  invisible(x)
}

# Both fields of the command (design Q2, decided 2026-11-05): `input` for
# Spark 4, which prefers it, and the deprecated `sql` for Spark 3.5, which
# has no `input` and ignores the unknown field.
sql_command_plan <- function(sql) {
  list(
    command = list(
      sql_command = list(
        sql = sql,
        input = list(sql = list(query = sql))
      )
    )
  )
}

# A query is an environment, so that the metrics of its last execution are
# kept on it.
new_query <- function(con, sql, relation) {
  x <- new.env(parent = emptyenv())
  x$con <- con
  x$sql <- sql
  x$relation <- relation
  x$operation_id <- NULL
  forget_run(x)
  class(x) <- "zuspark_query"
  x
}

# What a query keeps of its last run, before it has one. A run forgets the
# one before it as it starts, so that one that fails leaves nothing of an
# older run to be read as its own (#145).
forget_run <- function(x) {
  x$rows <- NULL
  x$metrics <- NULL
  x$observed_metrics <- list()
  x$skipped <- 0L
  x$reattaches <- 0L
  invisible(x)
}

# Executes the query's relation and collects its ArrowBatch payloads, each
# a whole IPC stream (design §5). start_offset, when the server sends it,
# must be the running total of the rows before it, and each row_count the
# batch's own rows.
fetch_batches <- function(x) {
  check_open(x$con)
  forget_run(x)
  batches <- vector("list", 16L)
  n <- 0L
  rows <- 0
  keep_operation <- function(op) {
    x$operation_id <- op
  }
  keep_batch <- function(response) {
    batch <- response$arrow_batch
    if (is.null(batch)) {
      return()
    }
    offset <- batch$start_offset
    if (!is.null(offset) && offset != rows) {
      zuspark_abort(
        "zuspark_protocol_error",
        sprintf(
          "A batch starts at row %s, but %s rows came before it.",
          count_text(offset),
          count_text(rows)
        )
      )
    }
    rows <<- rows + batch_rows(batch)
    n <<- n + 1L
    if (n > length(batches)) {
      length(batches) <<- 2L * length(batches)
    }
    batches[[n]] <<- batch$data %||% raw()
  }
  run <- execute_plan(
    x$con,
    list(root = x$relation),
    on_response = keep_batch,
    on_operation = keep_operation
  )
  if (n == 0L) {
    zuspark_abort(
      "zuspark_protocol_error",
      "The server finished the query without sending a batch, not even its schema."
    )
  }
  # Kept only for a run that completed. Converting its rows can still fail
  # (a lossy column), and dbFetch() reads `rows` to retry.
  x$rows <- rows
  x$metrics <- run$metrics
  x$observed_metrics <- run$observed_metrics
  x$skipped <- run$skipped
  x$reattaches <- run$reattaches
  list(batches = batches[seq_len(n)], rows = rows)
}

# The rows of one ArrowBatch, which must be its row_count (design §7.5).
# zuarrow counts them from the record batch headers, decoding no column;
# a total checked only at the end lets a wrong count per batch through,
# and spark_fetch() and spark_execute() checked none (#153).
batch_rows <- function(batch) {
  claimed <- batch$row_count %||% 0
  data <- check_one_stream(batch$data %||% raw())
  held <- nrow(arrow_call(zuarrow::arrow_read(data, columns = integer())))
  if (claimed != held) {
    zuspark_abort(
      "zuspark_protocol_error",
      sprintf(
        "The server counted %s rows in a batch that holds %s.",
        count_text(claimed),
        count_text(held)
      )
    )
  }
  held
}

read_batches <- function(batches) {
  arrow_call(zuarrow::arrow_read(batches, lazy = TRUE))
}

read_command_rows <- function(data) {
  if (is.null(data) || !length(data)) {
    return(data.frame())
  }
  arrow_call(zuarrow::arrow_read(check_one_stream(data)))
}

# An ArrowBatch's data and a command's local relation are each one IPC
# stream. zuarrow reads the first stream in its input and ignores what
# follows its end-of-stream marker, so bytes there, a second stream for
# one, are refused here (#148).
check_one_stream <- function(data) {
  used <- ipc_stream_length(data)
  if (!is.na(used) && used < length(data)) {
    zuspark_abort(
      "zuspark_protocol_error",
      sprintf(
        "The server's Arrow data holds %.0f bytes after the end of its IPC stream.",
        length(data) - used
      )
    )
  }
  data
}

# The bytes taken by the first IPC stream in `data`, from its framing
# alone: each message is a 0xFFFFFFFF continuation marker (absent in the
# pre-1.0 framing), the metadata's int32 length, the metadata, and the
# body whose length the metadata's Message table holds; a length of zero
# ends the stream. NA when the framing does not parse, for zuarrow to say
# why.
ipc_stream_length <- function(data) {
  n <- length(data)
  pos <- 0
  repeat {
    if (pos == n) {
      return(pos)
    }
    if (pos + 4 > n) {
      return(NA_real_)
    }
    len <- ipc_int32(data, pos)
    pos <- pos + 4
    if (len == -1) {
      if (pos + 4 > n) {
        return(NA_real_)
      }
      len <- ipc_int32(data, pos)
      pos <- pos + 4
    }
    if (len == 0) {
      return(pos)
    }
    if (len < 0 || len > n - pos) {
      return(NA_real_)
    }
    body <- ipc_body_length(data, pos, len)
    pos <- pos + len
    if (is.na(body) || body > n - pos) {
      return(NA_real_)
    }
    pos <- pos + body
  }
}

# The bodyLength of the flatbuffer Message of `len` bytes at offset
# `start`: field 3 of the root table, an int64, 0 when absent.
ipc_body_length <- function(data, start, len) {
  end <- start + len
  if (len < 4) {
    return(NA_real_)
  }
  table <- start + ipc_uint32(data, start)
  if (table + 4 > end) {
    return(NA_real_)
  }
  vtable <- table - ipc_int32(data, table)
  if (vtable < start || vtable + 4 > end) {
    return(NA_real_)
  }
  size <- ipc_uint16(data, vtable)
  if (size < 4 || vtable + size > end) {
    return(NA_real_)
  }
  if (size < 12) {
    return(0)
  }
  field <- ipc_uint16(data, vtable + 10)
  if (field == 0) {
    return(0)
  }
  if (table + field + 8 > end) {
    return(NA_real_)
  }
  low <- ipc_uint32(data, table + field)
  high <- ipc_int32(data, table + field + 4)
  if (high < 0 || high >= 2^21) {
    return(NA_real_)
  }
  high * 2^32 + low
}

# Little-endian integers at a zero-based offset, as doubles, so that no
# value becomes NA_integer_.
ipc_uint16 <- function(data, at) {
  sum(as.integer(data[at + 1:2]) * c(1, 256))
}

ipc_uint32 <- function(data, at) {
  sum(as.integer(data[at + 1:4]) * c(1, 256, 65536, 16777216))
}

ipc_int32 <- function(data, at) {
  x <- ipc_uint32(data, at)
  if (x >= 2^31) x - 2^32 else x
}

# zuarrow's format, limit and codec errors are how it reports hostile
# input: the server sent bytes that are not what the protocol says (design
# §7.5), or that claim more than zuarrow's limits allow, or a compressed
# buffer that does not decompress. Everything else, a lossy column for
# one, reaches the caller as zuarrow raised it.
arrow_call <- function(expr) {
  tryCatch(
    expr,
    zuarrow_format_error = function(e) arrow_protocol_error(e, "is malformed"),
    zuarrow_limit_error = function(e) {
      arrow_protocol_error(e, "is over zuarrow's limits")
    },
    zuarrow_codec_error = function(e) {
      arrow_protocol_error(e, "does not decompress")
    }
  )
}

arrow_protocol_error <- function(e, what) {
  zuspark_abort(
    "zuspark_protocol_error",
    sprintf("The server's Arrow data %s: %s", what, conditionMessage(e)),
    parent = e
  )
}

check_sql <- function(sql) {
  if (!is_string(sql)) {
    zuspark_abort("zuspark_error", "`sql` must be a single, non-empty string.")
  }
  invisible(sql)
}

check_query <- function(x) {
  if (!inherits(x, "zuspark_query")) {
    zuspark_abort(
      "zuspark_error",
      "`x` must be a query from `spark_sql()`; a command's rows are already a data frame."
    )
  }
  invisible(x)
}
