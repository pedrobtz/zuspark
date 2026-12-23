# Errors (design §8): every condition inherits from zuspark_error, and
# Spark's ErrorInfo reaches the caller as fields.

test_that("a Spark error is a zuspark_sql_error with Spark's fields", {
  cnd <- as_zuspark_error(spark_status_condition())
  expect_s3_class(cnd, c("zuspark_sql_error", "zuspark_error"))
  # zugrpc's classes are kept behind zuspark's.
  expect_s3_class(cnd, "zugrpc_error_internal")
  expect_identical(cnd$error_class, "TABLE_OR_VIEW_NOT_FOUND")
  expect_identical(cnd$sql_state, "42P01")
  expect_identical(cnd$message_parameters, c(relationName = "`no_such_table`"))
  expect_identical(cnd$classes[[1]], "org.apache.spark.sql.catalyst.ExtendedAnalysisException")
  expect_identical(cnd$error_id, "03dec9d6-18b5-422a-a050-f3c37925a892")
  expect_identical(cnd$grpc_status, "INTERNAL")
  expect_match(conditionMessage(cnd), "^\\[TABLE_OR_VIEW_NOT_FOUND\\]")
  expect_s3_class(cnd$parent, "zugrpc_error")
})

test_that("a status without Spark's ErrorInfo is a zuspark_rpc_error", {
  cnd <- as_zuspark_error(grpc_status_condition("UNAVAILABLE", "connection refused"))
  expect_s3_class(cnd, c("zuspark_rpc_error", "zuspark_error", "zugrpc_error_unavailable"))
  expect_identical(cnd$grpc_status, "UNAVAILABLE")
  cnd <- as_zuspark_error(grpc_transport_condition())
  expect_s3_class(cnd, c("zuspark_rpc_error", "zugrpc_error_transport"))
})

test_that("other conditions pass through", {
  e <- simpleError("x")
  expect_identical(as_zuspark_error(e), e)
})

test_that("a failing query raises the Spark error and releases its execution", {
  calls <- local_replay("error-details", responses = list(`3` = function(messages) {
    list(spark_status_condition(error_id = decode_fixture("error-details", 5, "request")$error_id))
  }))
  con <- replay_connect("error-details")
  err <- tryCatch(spark_sql(con, "SELECT * FROM no_such_table"), error = identity)
  expect_s3_class(err, "zuspark_sql_error")
  expect_identical(calls$methods[[4]], "ReleaseExecute")
  expect_false(is.null(calls$requests[[4]]$release_all))

  details <- spark_error_details(err)
  expect_identical(calls$requests[[5]]$error_id, err$error_id)
  expect_length(details, 1L)
  root <- details[[1]]
  expect_match(root$type[[1]], "AnalysisException")
  expect_identical(root$error_class, "TABLE_OR_VIEW_NOT_FOUND")
  expect_identical(root$sql_state, "42P01")
  expect_s3_class(root$stack, "data.frame")
  expect_gt(nrow(root$stack), 0L)
  expect_identical(root$contexts$fragment, "no_such_table")
  expect_true(is.na(root$cause))
  spark_disconnect(con)
})

test_that("error details need a Spark error with an id", {
  local_replay("connect")
  con <- replay_connect("connect")
  expect_error(spark_error_details(simpleError("x"), con), class = "zuspark_error")
  no_id <- as_zuspark_error(spark_status_condition(error_id = NA))
  expect_error(spark_error_details(no_id, con), "enrichError", class = "zuspark_error")
  # Built here rather than raised, it has no connection of its own.
  expect_null(no_id$con)
  close_connection(con)
})

test_that("a unary call's deadline reaches the transport, and its expiry is an rpc error", {
  local_replay("connect")
  con <- replay_connect("connect", deadline = 7)
  seen <- NULL
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    seen <<- deadline
    stop(grpc_status_condition("DEADLINE_EXCEEDED", "deadline exceeded"))
  }
  err <- tryCatch(spark_config(con), error = identity)
  expect_identical(seen, 7)
  expect_s3_class(err, c("zuspark_rpc_error", "zugrpc_error_deadline_exceeded"))
  close_connection(con)
})

test_that("the default deadline is thirty seconds", {
  local_replay("connect")
  con <- replay_connect("connect")
  expect_identical(con$deadline, 30)
  close_connection(con)
})

test_that("Spark's JSON metadata parses", {
  expect_identical(parse_json_strings('["a","b"]'), c("a", "b"))
  expect_identical(parse_json_strings('{"k":"v","x":""}'), c(k = "v", x = ""))
  expect_identical(parse_json_strings('{"q":"say \\"hi\\"\\n","u":"\\u00e9"}'), c(q = "say \"hi\"\n", u = "é"))
  expect_identical(parse_json_strings(NA), character())
  expect_identical(parse_json_strings("[]"), character())
})

test_that("details the server no longer holds are an error, not an empty entry", {
  # The FetchErrorDetails answer (call 5) as the server gives it for an
  # error id it has dropped: the session, and no errors.
  recorded <- decode_fixture("error-details", 5)
  empty <- encode_response(
    list(session_id = recorded$session_id, server_side_session_id = recorded$server_side_session_id),
    "FetchErrorDetails"
  )
  local_replay("error-details", responses = list(
    `3` = function(messages) {
      list(spark_status_condition(error_id = decode_fixture("error-details", 5, "request")$error_id))
    },
    `5` = empty
  ))
  con <- replay_connect("error-details")
  err <- tryCatch(spark_sql(con, "SELECT * FROM no_such_table"), error = identity)
  gone <- tryCatch(spark_error_details(err), error = identity)
  expect_s3_class(gone, "zuspark_error")
  expect_identical(gone$error_id, err$error_id)
  close_connection(con)
})

test_that("a server without FetchErrorDetails keeps zugrpc's classes on its error", {
  local_replay("error-details", responses = list(
    `3` = function(messages) {
      list(spark_status_condition(error_id = decode_fixture("error-details", 5, "request")$error_id))
    },
    `5` = function(bytes) stop(grpc_status_condition("UNIMPLEMENTED", "Method not found"))
  ))
  con <- replay_connect("error-details")
  err <- tryCatch(spark_sql(con, "SELECT * FROM no_such_table"), error = identity)
  gone <- tryCatch(spark_error_details(err), error = identity)
  expect_s3_class(gone, "zuspark_rpc_error")
  expect_s3_class(gone, "zugrpc_error_unimplemented")
  expect_match(conditionMessage(gone), "predates Spark 4.0", fixed = TRUE)
  close_connection(con)
})

test_that("Spark's JSON values parse whole: empty, and values that are not strings (#130)", {
  # Spark 4.2.1's NESTED_AGGREGATE_FUNCTION has `messageParameters: {}`.
  cnd <- as_zuspark_error(spark_status_condition(
    error_class = "NESTED_AGGREGATE_FUNCTION",
    sql_state = "42607",
    parameters = "{}"
  ))
  expect_identical(cnd$message_parameters, character())
  expect_identical(parse_json_strings("{}"), character())
  expect_identical(parse_json_strings(" { } "), character())
  expect_identical(parse_json_strings("[]"), character())
  # Only the value that is not a string is skipped.
  expect_identical(parse_json_strings('{"a":null}'), character())
  expect_identical(parse_json_strings('{"a":"x","b":null}'), c(a = "x"))
  expect_identical(parse_json_strings('{"a":"x","b":1}'), c(a = "x"))
  expect_identical(parse_json_strings('{"a":1.5e3,"b":"z","c":true}'), c(b = "z"))
  expect_identical(parse_json_strings('{"a":["x","y"],"b":"z"}'), c(b = "z"))
  expect_identical(parse_json_strings('{"a":{"k":"v"},"b":"z"}'), c(b = "z"))
  expect_identical(parse_json_strings('["a",null,1,["b"],{"c":"d"},"e"]'), c("a", "e"))
  # Strings that look like structure are only strings.
  expect_identical(parse_json_strings('{"a":"{\\"b\\":\\"c\\"}","d":"]"}'), c(a = '{"b":"c"}', d = "]"))
  # Text that is not one JSON array or object gives no values, never an error.
  for (bad in c('{"a":"x"', '{"a" "x"}', '["a" "b"]', '{"a":}', '{"a":"x",}', '["a",]', '{"a":"x"}x', '"abc"', "{", "[", "nul", '{1:"x"}', strrep("[", 10000))) {
    expect_identical(parse_json_strings(bad), character(), label = bad)
  }
})

test_that("parse_json_strings() reads Spark's JSON as jsonlite does (#109)", {
  # 413 arrays and objects of strings: every escape, \u in either case,
  # surrogate pairs, raw non-ASCII, whitespace between tokens, empty
  # strings and keys, repeated keys.
  corpus <- json_corpus()
  expect_gt(length(corpus), 400L)
  compare <- function() {
    for (case in corpus) {
      expect_identical(parse_json_strings(case$json), case$expected, label = case$json)
    }
  }
  compare()
  # The same outside a UTF-8 locale, in a hostile session.
  withr::local_locale(c(LC_CTYPE = "C"))
  withr::local_options(OutDec = ",", scipen = -5, digits = 3)
  compare()
})

test_that("a status of any shape converts, and only Spark's ErrorInfo makes a sql error (#148)", {
  status <- function(details) {
    cnd <- grpc_status_condition("INTERNAL", "m")
    cnd$details <- details
    cnd
  }
  spark_info <- spark_status_condition()$details$details$ErrorInfo
  rpc <- list(
    atomic_status = "raw-string",
    atomic_details = list(code = 13L, message = "m", details = "x"),
    atomic_info = list(code = 13L, message = "m", details = list(ErrorInfo = "x")),
    domain_not_a_string = list(details = list(ErrorInfo = list(domain = list("org.apache.spark"))))
  )
  for (name in names(rpc)) {
    cnd <- tryCatch(as_zuspark_error(status(rpc[[name]])), error = identity)
    expect_s3_class(cnd, "zuspark_rpc_error")
    expect_s3_class(cnd, "zugrpc_error_internal")
    expect_identical(cnd$grpc_status, "INTERNAL", label = name)
  }

  # Metadata that is not Spark's map of strings gives NA, not a crash.
  odd <- list(
    as_list = list(errorClass = "A", sqlState = 1, errorId = list("x"), messageParameters = NULL),
    as_number = 1,
    absent = NULL
  )
  for (name in names(odd)) {
    info <- spark_info
    info["metadata"] <- list(odd[[name]])
    info["reason"] <- list(if (name == "as_list") 1)
    cnd <- tryCatch(as_zuspark_error(status(list(message = "m", details = list(ErrorInfo = info)))), error = identity)
    expect_s3_class(cnd, "zuspark_sql_error")
    expect_identical(cnd$error_class, if (name == "as_list") "A" else NA_character_, label = name)
    expect_identical(cnd$sql_state, NA_character_, label = name)
    expect_identical(cnd$error_id, NA_character_, label = name)
    expect_identical(cnd$message_parameters, character(), label = name)
    expect_identical(cnd$classes, character(), label = name)
    expect_identical(cnd$reason, NA_character_, label = name)
  }
})

test_that("Spark's ErrorInfo is found among all the details (#148)", {
  cnd <- spark_status_condition()
  spark_info <- cnd$details$details$ErrorInfo
  other <- list(reason = "r", domain = "com.other", metadata = c(errorClass = "OTHER"))
  orders <- list(
    second = list(ErrorInfo = other, ErrorInfo = spark_info),
    after_debug = list(DebugInfo = list(detail = "x"), ErrorInfo = spark_info),
    after_unknown = list(`x.y.Z` = list(type_url = "x/x.y.Z", value = as.raw(1)), ErrorInfo = other, ErrorInfo = spark_info)
  )
  for (name in names(orders)) {
    cnd$details$details <- orders[[name]]
    err <- as_zuspark_error(cnd)
    expect_s3_class(err, "zuspark_sql_error")
    expect_identical(err$error_class, "TABLE_OR_VIEW_NOT_FOUND", label = name)
    expect_identical(err$message_parameters, c(relationName = "`no_such_table`"), label = name)
  }
  cnd$details$details <- list(ErrorInfo = other)
  expect_s3_class(as_zuspark_error(cnd), "zuspark_rpc_error")
})

test_that("error details whose root or cause is out of range are a protocol error (#148)", {
  recorded <- decode_fixture("error-details", 5)
  one <- recorded$errors[[1]]
  answer <- function(root, causes) {
    errors <- lapply(seq_along(causes), function(i) {
      e <- one
      e$message <- sprintf("error %d", i - 1L)
      e$cause_idx <- causes[[i]]
      e
    })
    encode_response(
      list(
        session_id = recorded$session_id,
        server_side_session_id = recorded$server_side_session_id,
        root_error_idx = root,
        errors = errors
      ),
      "FetchErrorDetails"
    )
  }
  details_of <- function(response) {
    local_replay("error-details", responses = list(
      `3` = function(messages) {
        list(spark_status_condition(error_id = decode_fixture("error-details", 5, "request")$error_id))
      },
      `5` = response
    ))
    con <- replay_connect("error-details")
    withr::defer(close_connection(con))
    err <- tryCatch(spark_sql(con, "SELECT * FROM no_such_table"), error = identity)
    tryCatch(spark_error_details(err), error = identity)
  }

  # In range: the root first, and each cause an index into the list.
  got <- details_of(answer(2, list(NULL, 0, 1)))
  expect_identical(vapply(got, `[[`, "", "message"), c("error 2", "error 0", "error 1"))
  expect_identical(vapply(got, `[[`, 1L, "cause"), c(3L, NA, 2L))

  bad <- list(
    root_past_end = answer(2, list(1, NULL)),
    root_negative = answer(-1, list(1, NULL)),
    cause_past_end = answer(0, list(2, NULL)),
    cause_negative = answer(0, list(-1, NULL))
  )
  for (name in names(bad)) {
    expect_s3_class(details_of(bad[[name]]), "zuspark_protocol_error")
  }
})

test_that("an error id that is not one string is a zuspark_error, and nothing is sent (#144)", {
  fake <- local_fake_spark()
  con <- fake_connect()
  sent <- length(fake$methods)
  for (id in list(c("a", "b"), character(), NA_character_, "", 1)) {
    err <- as_zuspark_error(spark_status_condition())
    err$error_id <- id
    expect_error(spark_error_details(err, con), class = "zuspark_error")
  }
  expect_identical(length(fake$methods), sent)
  close_connection(con)
})

test_that("every class zuspark_abort() is called with gives a class vector without repeats (#156)", {
  # Each literal first argument of a zuspark_abort() call in the
  # namespace's functions, those defined inside them included.
  classes <- character()
  # An empty argument, as in x[, 1] or a formal without a default, is the
  # empty symbol, which can't be passed on: skipped.
  walk_parts <- function(parts) {
    for (i in seq_along(parts)) if (!identical(as.character(parts[i]), "")) walk(parts[[i]])
  }
  walk <- function(x) {
    if (is.call(x)) {
      if (identical(x[[1L]], as.name("zuspark_abort")) && length(x) > 1L && is.character(x[[2L]])) {
        classes <<- c(classes, x[[2L]])
      }
      walk_parts(as.list(x)[-1L])
    } else if (is.expression(x) || is.pairlist(x) || is.list(x)) {
      walk_parts(as.list(x))
    }
  }
  ns <- asNamespace("zuspark")
  for (name in ls(ns, all.names = TRUE)) {
    f <- get(name, envir = ns)
    if (is.function(f) && !is.primitive(f)) walk(body(f))
  }
  expect_gt(length(classes), 50L)
  for (cls in unique(classes)) {
    cnd <- tryCatch(zuspark_abort(cls, "m"), error = identity)
    expect_identical(class(cnd), unique(c(cls, "zuspark_error", "error", "condition")), label = cls)
  }
})
