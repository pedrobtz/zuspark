# Sessions (design §7.2), replayed from tests/testthat/fixtures/: `session`
# (connect, read, set and unset settings, disconnect) and `connect`
# (connect and disconnect only).

test_that("connect, read, set, unset and disconnect replay", {
  calls <- local_replay("session", exhaust = TRUE)
  con <- replay_connect("session")
  expect_s3_class(con, "zuspark_connection")
  expect_identical(calls$methods, c("Config", "AnalyzePlan"))
  expect_identical(spark_version(con), "4.2.1")

  ids <- spark_session_id(con)
  expect_identical(ids[["client"]], fixture_session_id("session"))
  expect_identical(ids[["server"]], decode_fixture("session", 1)$server_side_session_id)

  got <- spark_config(con, "spark.sql.session.timeZone", "zuspark.no.such.key")
  expect_identical(got, c(spark.sql.session.timeZone = "Etc/UTC", zuspark.no.such.key = NA))

  old <- spark_config(con, spark.sql.session.timeZone = "UTC", zuspark.test.key = NULL)
  expect_identical(old, c(spark.sql.session.timeZone = "Etc/UTC", zuspark.test.key = NA))

  expect_true(spark_disconnect(con))
  expect_identical(
    calls$methods,
    c("Config", "AnalyzePlan", "Config", "Config", "Config", "Config", "ReleaseSession")
  )
  expect_false(spark_disconnect(con))
})

test_that("reading every setting returns a named character vector", {
  local_replay("connect")
  # get_all is the first call of every connect; read its answer the same way.
  con <- replay_connect("connect")
  all <- config_pairs(decode_fixture("connect", 1))
  expect_type(all, "character")
  expect_true(all(nzchar(names(all))))
  expect_contains(names(all), "spark.app.name")
  spark_disconnect(con)
})

test_that("every request carries the session, user and client type", {
  calls <- local_replay("connect", exhaust = TRUE)
  con <- replay_connect("connect")
  spark_disconnect(con)
  for (req in calls$requests) {
    expect_identical(req$session_id, fixture_session_id("connect"))
    expect_identical(req$user_context$user_id, "zuspark")
    expect_match(req$client_type, "^zuspark zuspark/\\S+ spark/4\\.2\\.1 os/\\S+ r/\\S+$")
  }
})

test_that("the server-side id is sent back once it is known", {
  calls <- local_replay("connect")
  con <- replay_connect("connect")
  spark_disconnect(con)
  server <- decode_fixture("connect", 1)$server_side_session_id
  expect_null(calls$requests[[1]]$client_observed_server_side_session_id)
  expect_identical(calls$requests[[2]]$client_observed_server_side_session_id, server)
})

test_that("the requests have the recorded shape", {
  calls <- local_replay("session")
  con <- replay_connect("session")
  spark_config(con, "spark.sql.session.timeZone", "zuspark.no.such.key")
  spark_config(con, spark.sql.session.timeZone = "UTC", zuspark.test.key = NULL)
  spark_disconnect(con)
  for (n in seq_along(calls$requests)) {
    sent <- calls$requests[[n]]
    recorded <- decode_fixture("session", n, "request")
    sent$client_type <- recorded$client_type <- NULL
    expect_identical(sent, recorded, label = sprintf("request %d", n))
  }
})

test_that("a server below 3.5.0 is refused", {
  old <- decode_fixture("connect", 2)
  old$spark_version$version <- "3.4.1"
  local_replay("connect", responses = list(`2` = encode_response(old, "AnalyzePlan")))
  expect_error(replay_connect("connect"), "Spark 3.4.1", class = "zuspark_version_error")
})

test_that("a changed server-side session id is a session error", {
  local_replay("connect", responses = list(`2` = function(bytes) {
    x <- zuproto::proto_decode(bytes, "spark.connect.AnalyzePlanResponse", spark_pool())
    x$server_side_session_id <- "00000000-0000-4000-8000-000000000000"
    encode_response(x, "AnalyzePlan")
  }))
  expect_error(
    replay_connect("connect"),
    "lost this session",
    class = "zuspark_session_error"
  )
})

test_that("an answer for another client session is a session error", {
  local_replay("connect", responses = list(`1` = function(bytes) {
    x <- zuproto::proto_decode(bytes, "spark.connect.ConfigResponse", spark_pool())
    x$session_id <- "00000000-0000-4000-8000-000000000000"
    encode_response(x, "Config")
  }))
  expect_error(replay_connect("connect"), class = "zuspark_session_error")
})

test_that("a released session cannot be used", {
  local_replay("connect")
  con <- replay_connect("connect")
  close_connection(con)
  expect_error(spark_config(con), "released", class = "zuspark_session_error")
})

test_that("a server without ReleaseSession (Spark 3.5) still disconnects", {
  local_replay("connect", responses = list(`3` = function(bytes) {
    stop(grpc_status_condition("UNIMPLEMENTED", "Method not found"))
  }))
  con <- replay_connect("connect")
  expect_true(spark_disconnect(con))
  expect_true(is_released(con))
})

test_that("a failed connect closes what it opened", {
  closed <- FALSE
  real_close <- close_connection
  local_mocked_bindings(close_connection = function(con) {
    closed <<- TRUE
    real_close(con)
  })
  local_replay("connect", responses = list(`2` = function(bytes) {
    stop(grpc_status_condition("UNAVAILABLE", "connection refused"))
  }))
  expect_error(replay_connect("connect"), class = "zugrpc_error_unavailable")
  expect_true(closed)
})

test_that("the connection prints without its token", {
  local_replay("connect")
  con <- replay_connect("connect", url = "sc://fixture.invalid/;token=secret")
  out <- capture.output(print(con))
  expect_false(any(grepl("secret", out)))
  expect_match(out[[1]], "token=<redacted>")
  close_connection(con)
})

test_that("a token is sent as a bearer authorization header", {
  u <- parse_spark_url("sc://fixture.invalid/;token=secret;x-team=a")
  expect_identical(
    connection_metadata(u, c(`x-extra` = "b")),
    c(`x-team` = "a", `x-extra` = "b")
  )
  expect_identical(connection_metadata(parse_spark_url("sc://h")), character())

  local_replay("connect")
  con <- replay_connect("connect", url = "sc://fixture.invalid/;token=secret")
  expect_identical(con$endpoint, "https://fixture.invalid:15002")
  close_connection(con)
})

test_that("the token goes to zugrpc as call credentials, not channel headers (#163)", {
  # The token must arrive in what zugrpc sends (sent_metadata()), and only
  # in its credentials.
  got <- connect_channel("sc://fixture.invalid/;token=secret;x-team=a")
  expect_false("authorization" %in% names(got$ch$headers))
  expect_s3_class(got$ch$credentials, "zugrpc_credentials")
  expect_identical(
    sent_metadata(got$ch),
    c(`x-team` = "a", authorization = "Bearer secret")
  )
  close_connection(got$con)

  # Without TLS only to localhost, as PySpark's local credentials.
  got <- connect_channel("sc://localhost/;token=secret")
  expect_identical(got$con$endpoint, "http://localhost:15002")
  expect_identical(sent_metadata(got$ch)[["authorization"]], "Bearer secret")
  close_connection(got$con)

  # An authorization header of the caller's own is sent the same way.
  got <- connect_channel(
    "sc://fixture.invalid/;use_ssl=true",
    headers = c(Authorization = "Basic abc")
  )
  expect_false("authorization" %in% names(got$ch$headers))
  expect_identical(sent_metadata(got$ch), c(authorization = "Basic abc"))
  close_connection(got$con)

  # Two of them, or one in the clear to another host, is refused.
  expect_error(
    connect_channel("sc://fixture.invalid/;token=secret", headers = c(authorization = "Basic abc")),
    class = "zuspark_url_error"
  )
  expect_error(
    connect_channel("sc://fixture.invalid/;authorization=Basic%20abc"),
    class = "zuspark_url_error"
  )
})

test_that("`...` and arguments become parameters of the string", {
  expect_identical(append_url_params("sc://h", list(a = "x y")), "sc://h/;a=x%20y")
  expect_identical(append_url_params("sc://h/;b=1", list(c = TRUE)), "sc://h/;b=1;c=true")
  expect_error(append_url_params("sc://h", list("x")), class = "zuspark_url_error")
})

test_that("`...` parameters go before a query or fragment, so the token is kept (#128)", {
  urls <- c(
    "sc://fixture.invalid?x=1", "sc://fixture.invalid/#frag", "sc://fixture.invalid/?x=1#f",
    "sc://fixture.invalid#f?x=1", "sc://fixture.invalid/", "sc://fixture.invalid",
    "sc://fixture.invalid/;x-team=a", "sc://fixture.invalid/;x-team=a?x=1"
  )
  for (url in urls) {
    got <- connect_channel(url, token = "t")
    expect_identical(got$con$endpoint, "https://fixture.invalid:15002", label = url)
    expect_identical(sent_metadata(got$ch)[["authorization"]], "Bearer t", label = url)
    expect_match(got$con$url, "/;(x-team=<redacted>;)?token=<redacted>([?#]|$)", label = url)
    close_connection(got$con)
  }
  expect_identical(
    append_url_params("sc://h/;a=1?x=1#f", list(b = 2L)),
    "sc://h/;a=1;b=2?x=1#f"
  )
  expect_identical(append_url_params("sc://h#f", list(b = 2L)), "sc://h/;b=2#f")
  # A key that would change the string's structure is refused.
  for (key in c("a;b", "a=b", "a?b", "a#b", "a/b")) {
    expect_error(
      append_url_params("sc://h", stats::setNames(list("v"), key)),
      class = "zuspark_url_error"
    )
  }
})

test_that("the client type follows PySpark's layout and limit", {
  expect_match(client_type("my-app"), "^my-app zuspark/")
  withr::local_envvar(SPARK_CONNECT_USER_AGENT = "from-env")
  expect_match(client_type(), "^from-env zuspark/")
  expect_error(client_type(strrep("a", 2049)), class = "zuspark_url_error")
})

test_that("the user agent may have 2048 characters once quoted as PySpark quotes it (#117)", {
  # PySpark 4.2.1: len(urllib.parse.quote(user_agent)) > 2048 is refused.
  # quote() keeps letters, digits, '_.-~' and '/', and writes any other
  # character as the %XX of each of its UTF-8 bytes. The corpus of #110
  # holds PySpark's own verdicts on these lengths.
  agent <- function(unit, cost, total) {
    n <- total %/% cost
    paste0(strrep(unit, n), strrep("a", total - n * cost))
  }
  check <- function() {
    units <- list(c("a", 1), c("/", 1), c("~", 1), c("\u00e9", 6), c(" ", 3), c("!", 3), c("\u20ac", 9))
    for (u in units) {
      cost <- as.integer(u[[2L]])
      for (total in c(2047L, 2048L)) {
        expect_match(client_type(agent(u[[1L]], cost, total)), " zuspark/", label = paste(u[[1L]], total))
      }
      err <- condition_of(client_type(agent(u[[1L]], cost, 2049L)))
      expect_s3_class(err, "zuspark_url_error")
      expect_identical(err$part, "user_agent", label = u[[1L]])
    }
    mix <- paste0(strrep("\u00e9", 300), strrep("/", 248))
    expect_match(client_type(mix), " zuspark/")
    expect_error(client_type(paste0(mix, "a")), class = "zuspark_url_error")
    # Marked after pasting: paste() would translate it to the locale's.
    latin1 <- paste0(strrep("\xe9", 341), c("aa", "aaa"))
    Encoding(latin1) <- "latin1"
    expect_match(client_type(latin1[[1L]]), " zuspark/")
    expect_error(client_type(latin1[[2L]]), class = "zuspark_url_error")
  }
  check()
  withr::local_options(OutDec = ",", scipen = -5, digits = 3)
  withr::local_locale(c(LC_COLLATE = "C", LC_CTYPE = "C", LC_TIME = "C"))
  check()
})

test_that("the user id defaults to SPARK_USER, then USER", {
  withr::local_envvar(SPARK_USER = "spark-user", USER = "user")
  expect_identical(default_user_id(), "spark-user")
  withr::local_envvar(SPARK_USER = "")
  expect_identical(default_user_id(), "user")
})

test_that("no connection string is a url error", {
  withr::local_envvar(SPARK_REMOTE = "")
  expect_error(spark_connect(), "SPARK_REMOTE", class = "zuspark_url_error")
})

test_that("mixing reads and sets in one call is refused", {
  local_replay("connect")
  con <- replay_connect("connect")
  expect_error(spark_config(con, "a", b = "1"), "not both", class = "zuspark_error")
  close_connection(con)
})

test_that("zuspark_info() reports the protocol pin", {
  info <- zuspark_info()
  expect_s3_class(info, "zuspark_info")
  expect_identical(info$spark, "v4.2.1")
  expect_output(print(info), "Spark Connect protocol v4.2.1")
})

test_that("a session id with attributes, such as zuid's uuid, is kept as a plain string", {
  local_replay("connect")
  id <- structure(fixture_session_id("connect"), format = "uuid", class = c("zuid_uuid", "zuid"))
  con <- spark_connect("sc://fixture.invalid", session_id = id, user_id = "zuspark")
  expect_identical(spark_session_id(con)[["client"]], fixture_session_id("connect"))
  expect_true(spark_disconnect(con))
})

test_that("invalid connect arguments are zuspark errors naming the part", {
  local_replay("connect")
  bad <- list(
    list(args = list(user_id = 1), part = "user_id"),
    list(args = list(user_id = NA_character_), part = "user_id"),
    list(args = list(user_id = ""), part = "user_id"),
    list(args = list(user_agent = 1), part = "user_agent"),
    list(args = list(user_agent = NA_character_), part = "user_agent"),
    list(args = list(deadline = "soon"), part = "deadline"),
    list(args = list(deadline = -1), part = "deadline"),
    list(args = list(deadline = c(1, 2)), part = "deadline"),
    list(args = list(headers = c("bad name" = "v")), part = "headers"),
    list(args = list(headers = c(`x-ok` = "a\r\nb")), part = "headers"),
    list(args = list(headers = c(`x-ok` = "café")), part = "headers")
  )
  for (b in bad) {
    err <- tryCatch(do.call(spark_connect, c(list("sc://fixture.invalid"), b$args)), error = identity)
    expect_s3_class(err, "zuspark_url_error")
    expect_identical(err$part, b$part)
  }
})

test_that("`headers` arrives with the names and values given, or is refused (#131)", {
  refused <- list(
    list(x = c("a", "b")), list(a = list(b = "1")), list(a = "1", b = 2L), c(a = 1),
    list(a = NULL), list(a = NA_character_), c(a = NA_character_), list("1"), "1",
    c(a = "1", a = "2"), list(a = "1", a = "2"), c(a = "1", A = "2"), factor(c(a = "x"))
  )
  for (h in refused) {
    err <- condition_of(connect_channel("sc://fixture.invalid", headers = h))
    expect_s3_class(err, "zuspark_url_error")
    expect_identical(err$part, "headers", label = deparse(h))
  }
  accepted <- list(
    list(given = character(), sent = character()),
    list(given = list(), sent = character()),
    list(given = list(a = "1", `x-b` = "2"), sent = c(a = "1", `x-b` = "2")),
    list(given = c(`X-Team` = "a b"), sent = c(`x-team` = "a b"))
  )
  for (case in accepted) {
    got <- connect_channel("sc://fixture.invalid", headers = case$given)
    expect_identical(unname(got$ch$headers), unname(case$sent), label = deparse(case$given))
    expect_identical(names(got$ch$headers) %||% character(), names(case$sent) %||% character())
    close_connection(got$con)
  }
})

test_that("what zugrpc would refuse is a zuspark_url_error before zugrpc is called (#103)", {
  # Each raised zugrpc_error_argument from grpc_channel(), grpc_keepalive()
  # or grpc_bearer_token().
  bad <- list(
    list(url = "sc://localhost/;grpc_max_message_size=5000000000", part = "parameter"),
    list(url = "sc://localhost/;grpc_keepalive_time_ms=1e300", part = "parameter"),
    list(url = "sc://localhost/;grpc_keepalive_timeout_ms=0.5", part = "parameter"),
    list(url = "sc://localhost/;grpc_keepalive_enabled=false;grpc_keepalive_time_ms=1e300", part = "parameter"),
    list(url = "sc://localhost", args = list(headers = c(a = "1", a = "2")), part = "headers"),
    list(url = "sc://localhost/;x-a=1", args = list(headers = c(`X-A` = "2")), part = "headers"),
    list(url = "sc://localhost/;x-a=1;X-a=2", part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(`content-type` = "x")), part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(te = "trailers")), part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(`grpc-timeout` = "1S")), part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(Host = "h")), part = "headers"),
    list(url = "sc://localhost/;grpc-encoding=gzip", part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(`x-key-bin` = "abc")), part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(`x!key` = "v")), part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(`x-key` = "a\tb")), part = "headers"),
    list(url = "sc://localhost", args = list(headers = c(`x-key` = "a\n")), part = "headers"),
    list(url = "sc://localhost", args = list(token = "tok\n"), part = "token"),
    list(url = "sc://localhost", args = list(token = " tok"), part = "token"),
    list(url = "sc://localhost", args = list(token = "tok "), part = "token"),
    list(url = "sc://localhost", args = list(token = "t\u00f6k"), part = "token"),
    list(url = "sc://localhost/;token=%C3%A9", part = "token"),
    list(url = "sc://localhost/;token=a%09b", part = "token"),
    list(url = "sc://h;a=1", part = "host"),
    list(url = "sc://b\u00fccher.example", part = "host"),
    list(url = "sc://[fe80::1%25eth0]", part = "host"),
    list(url = "sc://h_!.example", part = "host")
  )
  for (b in bad) {
    err <- condition_of(do.call(connect_channel, c(list(b$url), b$args)))
    label <- paste(b$url, deparse(b$args))
    expect_s3_class(err, "zuspark_url_error")
    expect_false(inherits(err, "zugrpc_error"), label = label)
    expect_identical(err$part, b$part, label = label)
  }

  # Databricks adds its compute header in lower case; the caller's own, in
  # any case, is a repeat.
  local_replay("connect")
  err <- condition_of(spark_connect_databricks(
    "dbc-1.cloud.databricks.com", "dapi-x",
    headers = c(`X-Databricks-Session-Id` = "x")
  ))
  expect_s3_class(err, "zuspark_url_error")
  expect_identical(err$part, "headers")

  # An inner space is printable, and kept.
  got <- connect_channel("sc://localhost", token = "a b")
  expect_identical(sent_metadata(got$ch)[["authorization"]], "Bearer a b")
  close_connection(got$con)
})

test_that("a header parameter in the string is checked like `headers`", {
  err <- tryCatch(spark_connect("sc://fixture.invalid/;x-bad=a%0Ab"), error = identity)
  expect_s3_class(err, "zuspark_url_error")
  expect_identical(err$part, "headers")
})

test_that("keepalive and message sizes must be finite and positive", {
  for (u in c("sc://h/;grpc_keepalive_time_ms=0", "sc://h/;grpc_keepalive_timeout_ms=0",
              "sc://h/;grpc_max_message_size=1e400", "sc://h/;grpc_max_message_size=0")) {
    expect_error(parse_spark_url(u), class = "zuspark_url_error")
  }
})

test_that("numbers reach the server in full, not in scientific notation", {
  expect_identical(config_value(100000), "100000")
  expect_identical(config_value(1e15), "1000000000000000")
  expect_identical(config_value(0.25), "0.25")
  expect_identical(config_value(7L), "7")
  expect_identical(config_value(TRUE), "true")
  expect_identical(config_value("x"), "x")
  expect_identical(
    append_url_params("sc://h", list(grpc_max_message_size = 2e8)),
    "sc://h/;grpc_max_message_size=200000000"
  )
})

test_that("numbers are sent as the shortest text that reads back, whatever the session's options (#104)", {
  numbers <- c(
    "100000" = 1e5, "1000000000000000" = 1e15, "0.25" = 0.25, "200000000" = 2e8,
    "0.30000000000000004" = 0.1 + 0.2, "0.3333333333333333" = 1 / 3,
    "1000000000000000.5" = 1e15 + 0.5, "-0.5" = -0.5, "0.0000001" = 1e-7,
    "123456789.123" = 123456789.123, "9007199254740994" = 2^53 + 2,
    "-0.000000000000000000001" = -1e-21
  )
  check <- function() {
    for (i in seq_along(numbers)) {
      text <- names(numbers)[[i]]
      expect_identical(config_value(numbers[[i]]), text)
      expect_identical(
        append_url_params("sc://h", list(x = numbers[[i]])),
        paste0("sc://h/;x=", text)
      )
    }
    expect_identical(config_value(7L), "7")
    expect_identical(config_value(TRUE), "true")
    # Python's repr(), the exact shortest text, for 1029 doubles of every
    # magnitude (tools/python-numbers.py). as.numeric() is no oracle: it
    # reads "1000000000000000.5" back 0.125 away where long double is
    # double.
    shortest <- utils::read.csv(test_path("fixtures", "numbers", "shortest.csv"), colClasses = "character")
    expect_identical(number_text(double_from_hex(shortest$bits)), shortest$text)

    # What the server receives.
    calls <- local_replay("session")
    con <- replay_connect("session")
    spark_config(con, zuspark.test.fraction = 0.25)
    expect_identical(calls$requests[[4]]$operation$set$pairs[[1]]$value, "0.25")
    close_connection(con)
  }
  check()
  withr::local_options(OutDec = ",", scipen = -5, digits = 3)
  withr::local_locale(c(LC_COLLATE = "C", LC_CTYPE = "C", LC_TIME = "C"))
  check()
})

test_that("NA and non-finite values are refused as settings and parameters", {
  for (v in list(NA, NA_real_, NA_character_, Inf, NaN, c(1, 2), list(1))) {
    expect_error(config_value(v), class = "zuspark_error")
    expect_error(append_url_params("sc://h", list(x = v)), class = "zuspark_url_error")
  }
})

test_that("a saved connection, query or error does not hold the token", {
  secret <- "zuspark-test-secret-7f3a"
  url <- sprintf("sc://fixture.invalid/;token=%s", secret)
  # Serialised without the transport binding: in use it is zuspark's own
  # function, which holds no data, but here it is the fake channel, whose
  # closure reaches this test's `secret`.
  holds_token <- function(x, con) {
    fake <- con$transport
    con$transport <- NULL
    on.exit(con$transport <- fake)
    length(grepRaw(secret, serialize(x, NULL), fixed = TRUE)) > 0L
  }
  # Which fields hold it, to say where on failure.
  where_token <- function(x, con) {
    fake <- con$transport
    con$transport <- NULL
    on.exit(con$transport <- fake)
    envs <- if (is.environment(x)) x else as.environment(unclass(x))
    hits <- Filter(function(n) {
      length(grepRaw(secret, serialize(get(n, envs), NULL), fixed = TRUE)) > 0L
    }, ls(envs, all.names = TRUE))
    paste(hits, collapse = ", ")
  }

  local_replay("sql-query")
  con <- replay_connect("sql-query", url = url)
  q <- spark_sql(con, "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)")
  expect_false(holds_token(con, con), info = where_token(con, con))
  expect_false(holds_token(q, con), info = where_token(q, con))
  close_connection(con)

  local_replay("error-details", responses = list(`3` = function(messages) {
    list(spark_status_condition(error_id = decode_fixture("error-details", 5, "request")$error_id))
  }))
  con <- replay_connect("error-details", url = url)
  err <- tryCatch(spark_sql(con, "SELECT * FROM no_such_table"), error = identity)
  expect_s3_class(err, "zuspark_sql_error")
  expect_false(holds_token(err, con), info = where_token(err, con))
  close_connection(con)
})

test_that("a connection unserialised in another session cannot reach the channel", {
  local_replay("connect")
  con <- replay_connect("connect")
  copy <- unserialize(serialize(con, NULL))
  # Another R session has no channel under the copy's key.
  rm(list = copy$channel_key, envir = zuspark:::channels)
  expect_error(connection_channel(copy), class = "zuspark_session_error")
  close_connection(con)
})

test_that("every response path checks the session", {
  # One response per path answers for another server-side session; each
  # must be a session error. Config and the version call are tested above.
  moved <- function(x) {
    x$server_side_session_id <- "00000000-0000-4000-8000-000000000000"
    x
  }
  unary_moved <- function(scenario, n) {
    method <- fixture_calls(scenario)$method[[n]]
    encode_response(moved(decode_fixture(scenario, n)), method)
  }
  sql <- "SELECT id, id * 2 AS twice, CAST(id AS STRING) AS s FROM range(5)"

  # ExecutePlan's stream (sql-query call 5).
  local_replay("sql-query", responses = list(`5` = function(messages) edit_response(messages, 1L, moved)))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, sql)
  expect_error(spark_collect(q), class = "zuspark_session_error")
  close_connection(con)

  # The schema's AnalyzePlan (schema call 5).
  local_replay("schema", responses = list(`5` = unary_moved("schema", 5L)))
  con <- replay_connect("schema")
  q <- spark_sql(con, schema_sql)
  expect_error(spark_schema(q), class = "zuspark_session_error")
  close_connection(con)

  # FetchErrorDetails (error-details call 5).
  local_replay("error-details", responses = list(
    `3` = function(messages) {
      list(spark_status_condition(error_id = decode_fixture("error-details", 5, "request")$error_id))
    },
    `5` = unary_moved("error-details", 5L)
  ))
  con <- replay_connect("error-details")
  err <- tryCatch(spark_sql(con, "SELECT * FROM no_such_table"), error = identity)
  expect_error(spark_error_details(err), class = "zuspark_session_error")
  close_connection(con)

  # An inline ReleaseExecute (reattach call 12, a release_until).
  expect_false(is.null(decode_fixture("reattach", 12L, "request")$release_until))
  local_replay("reattach", responses = list(`12` = unary_moved("reattach", 12L)))
  con <- replay_connect("reattach")
  spark_config(con, spark.sql.execution.arrow.maxRecordsPerBatch = 100)
  q <- spark_sql(con, reattach_sql)
  expect_error(spark_collect(q), class = "zuspark_session_error")
  close_connection(con)
})

test_that("printed connection strings redact credentials and user information", {
  expect_identical(redact_url("sc://h:443/;token=abc;use_ssl=true"), "sc://h:443/;token=<redacted>;use_ssl=true")
  expect_identical(
    redact_url("sc://h/;authorization=Bearer%20xyz;x-api-key=k1;user_id=me"),
    "sc://h/;authorization=<redacted>;x-api-key=<redacted>;user_id=me"
  )
  expect_identical(redact_url("sc://user:pw@h:15002/;token=t"), "sc://h:15002/;token=<redacted>")
  expect_identical(redact_url("sc://h:15002"), "sc://h:15002")
})

test_that("a connect that fails after Config releases the session it made", {
  # Call 2 (SparkVersion) fails; call 3 of `connect` is its ReleaseSession.
  calls <- local_replay("connect", responses = list(`2` = function(bytes) {
    stop(grpc_status_condition("UNAVAILABLE", "connection reset"))
  }))
  expect_error(replay_connect("connect"), class = "zugrpc_error_unavailable")
  expect_identical(calls$methods, c("Config", "AnalyzePlan", "ReleaseSession"))
})

test_that("allow_reconnect must be TRUE or FALSE", {
  local_replay("connect")
  con <- replay_connect("connect")
  for (bad in list("yes", NA, c(TRUE, FALSE), 1)) {
    expect_error(spark_disconnect(con, allow_reconnect = bad), class = "zuspark_error")
  }
  expect_true(spark_disconnect(con))
})

test_that("non-ASCII ids reach the server as UTF-8 outside a UTF-8 locale, or are refused (#133)", {
  # Sys.setlocale() in the test process gives the same bytes as a child
  # started with LC_ALL=C: R reads its native encoding from LC_CTYPE.
  withr::local_locale(c(LC_CTYPE = "C"))
  utf8 <- "zo\u00eb"
  latin1 <- "zo\xeb"
  Encoding(latin1) <- "latin1"
  want <- as.raw(c(0x7a, 0x6f, 0xc3, 0xab))
  sent <- function(...) {
    calls <- local_replay("connect")
    con <- spark_connect(..., session_id = fixture_session_id("connect"))
    close_connection(con)
    calls$requests[[1]]
  }
  for (req in list(
    sent("sc://fixture.invalid/;user_id=zo%C3%AB"),
    sent("sc://fixture.invalid/;user_id=zo\u00eb"),
    sent("sc://fixture.invalid", user_id = utf8),
    sent("sc://fixture.invalid", user_id = latin1),
    sent("sc://fixture.invalid", user_id = "u", user_agent = latin1)
  )) {
    id <- if (req$user_context$user_id == "u") sub(" .*$", "", req$client_type) else req$user_context$user_id
    expect_identical(charToRaw(id), want)
  }
  expect_identical(append_url_params("sc://h", list(a = latin1)), "sc://h/;a=zo%C3%AB")

  # Bytes R can't read in this locale, or a percent-escape that is not
  # UTF-8, are zuspark errors, not zuproto's.
  # Where the locale reads the bytes after all (Windows' C locale is a
  # single-byte code page, and its R may stay UTF-8), they arrive as the
  # locale reads them, in UTF-8.
  native <- rawToChar(want)
  native_args <- list(
    list("sc://fixture.invalid", user_id = native),
    list("sc://fixture.invalid", user_agent = native),
    list(paste0("sc://fixture.invalid/;user_id=", native))
  )
  as_read <- iconv(native, "", "UTF-8")
  if (!is.na(as_read)) {
    for (args in native_args) {
      req <- do.call(sent, args)
      got <- if (!is.null(args$user_agent)) sub(" .*$", "", req$client_type) else req$user_context$user_id
      expect_identical(charToRaw(got), charToRaw(as_read))
    }
    native_args <- list()
  }
  for (args in c(native_args, list(list("sc://fixture.invalid/;user_id=zo%EB")))) {
    err <- condition_of(do.call(sent, args))
    expect_s3_class(err, "zuspark_error")
    expect_false(inherits(err, "zuproto_error"))
  }
})

test_that("a request zuproto can't encode is a zuspark_error (#133)", {
  withr::local_locale(c(LC_CTYPE = "C"))
  local_replay("session")
  con <- replay_connect("session")
  err <- condition_of(spark_config(con, rawToChar(as.raw(c(0x7a, 0xc3, 0xab)))))
  expect_s3_class(err, "zuspark_error")
  expect_s3_class(err$parent, "zuproto_error")
  close_connection(con)
})

test_that("a server that lost the session is a session error on every path (#155)", {
  for (class in paste0("INVALID_HANDLE.", c("SESSION_CHANGED", "SESSION_CLOSED", "SESSION_NOT_FOUND"))) {
    cnd <- as_zuspark_error(lost_session_condition(class))
    expect_s3_class(cnd, "zuspark_session_error")
    expect_s3_class(cnd, "zuspark_error")
    expect_false(inherits(cnd, "zuspark_sql_error"), label = class)
    # zugrpc's classes stay behind zuspark's, and Spark's fields are kept.
    expect_s3_class(cnd, "zugrpc_error_internal")
    expect_identical(cnd$error_class, class)
    expect_identical(cnd$message_parameters, c(handle = "x"))
  }
  expect_s3_class(as_zuspark_error(lost_session_condition("INVALID_HANDLE.OPERATION_NOT_FOUND")), "zuspark_sql_error")

  # After a restart the server answers every call with SESSION_CHANGED.
  local_replay("sql-query")
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  err <- as_zuspark_error(spark_status_condition(), con)
  changed <- lost_session_condition(handle = con$session_id)
  con$transport <- function(con, method, bytes, deadline, streaming = FALSE) {
    if (streaming) replay_stream(list(changed)) else stop(changed)
  }
  verbs <- list(
    sql = function() spark_sql(con, "SELECT 1"),
    collect = function() spark_collect(q),
    fetch = function() spark_fetch(q),
    execute = function() spark_execute(con, "SELECT 1"),
    schema = function() spark_schema(q),
    config = function() spark_config(con, "spark.app.name"),
    interrupt = function() spark_interrupt(con),
    details = function() spark_error_details(err)
  )
  for (verb in names(verbs)) {
    expect_error(verbs[[verb]](), class = "zuspark_session_error", label = verb)
  }
  close_connection(con)

  # A query whose release after ResultComplete finds the session closed.
  local_replay("sql-query", responses = list(`6` = function(bytes) stop(lost_session_condition("INVALID_HANDLE.SESSION_CLOSED"))))
  con <- replay_connect("sql-query")
  q <- spark_sql(con, query_sql())
  expect_error(spark_collect(q), class = "zuspark_session_error")
  close_connection(con)
})

test_that("spark_disconnect() returns TRUE whether or not the server kept the session (#155)", {
  release_answers <- list(
    # The first call since a restart: the new server holds no session for
    # the id, and answers without a server-side id.
    first_call = function(bytes) {
      x <- zuproto::proto_decode(bytes, "spark.connect.ReleaseSessionResponse", spark_pool())
      x$server_side_session_id <- NULL
      encode_response(x, "ReleaseSession")
    },
    # After a call, which made a fresh session for the id: its new id.
    after_a_call = function(bytes) {
      x <- zuproto::proto_decode(bytes, "spark.connect.ReleaseSessionResponse", spark_pool())
      x$server_side_session_id <- "00000000-0000-4000-8000-000000000000"
      encode_response(x, "ReleaseSession")
    },
    # Spark's own answer for a session it does not hold.
    not_found = function(bytes) stop(lost_session_condition("INVALID_HANDLE.SESSION_NOT_FOUND"))
  )
  for (name in names(release_answers)) {
    calls <- local_replay("connect", responses = list(`3` = release_answers[[name]]))
    con <- replay_connect("connect")
    key <- con$channel_key
    expect_identical(
      tryCatch(withVisible(spark_disconnect(con)), error = identity),
      list(value = TRUE, visible = FALSE),
      label = name
    )
    expect_identical(calls$methods[[3]], "ReleaseSession", label = name)
    expect_true(is_released(con))
    # The channel is closed and dropped; the released state stays while
    # the connection holds it, for its copies (#141).
    expect_null(channels[[key]]$channel)
    expect_false(spark_disconnect(con))
  }

  # A connection whose channel is not in this R session still says so.
  local_replay("connect")
  con <- replay_connect("connect")
  try(zugrpc::grpc_close(channels[[con$channel_key]]$channel), silent = TRUE)
  rm(list = con$channel_key, envir = channels)
  expect_error(spark_disconnect(con), class = "zuspark_session_error")
  expect_true(is_released(con))
})

test_that("a deadline is a positive number of seconds, sent as given on every route; a date-time is refused (#139, #120)", {
  fake <- local_fake_spark()
  now <- Sys.time()
  # Straddling 0, and a date-time ahead of, at and behind now: a date-time
  # would be the instant every later call ends, not a per-call budget.
  refused <- list(
    "-1e-9" = -1e-9, "0" = 0, "-0" = -0,
    "date-time ahead" = now + 1, "date-time now" = now, "date-time behind" = now - 1
  )
  # Below, at and above zugrpc's 1 ms read floor: zuspark sends them as
  # given and leaves what a sub-millisecond call does to zugrpc.
  accepted <- c(1e-9, 0.0009, 0.001, 0.0011, 30)
  routes <- deadline_routes()
  for (route in names(routes)) {
    before <- length(fake$methods)
    for (label in names(refused)) {
      err <- condition_of(routes[[route]](refused[[label]]))
      expect_s3_class(err, "zuspark_url_error")
      expect_identical(err$part, "deadline", label = paste(route, label))
    }
    # Refused before anything is sent.
    expect_identical(length(fake$methods), before, label = route)
    for (d in accepted) {
      from <- length(fake$methods) + 1L
      con <- routes[[route]](d)
      expect_identical(con$deadline, d, label = paste(route, d))
      expect_identical(sent_deadlines(fake, from), list(Config = d, AnalyzePlan = d), label = paste(route, d))
      close_connection(con)
    }
  }
})

test_that("each call of a session gets its own budget from connect to disconnect, and each release a short one (#139)", {
  for (d in c(2, 30)) {
    fake <- local_fake_spark()
    con <- fake_connect(deadline = d)
    q <- spark_sql(con, "SELECT 1 AS a")
    spark_schema(q)
    spark_collect(q)
    spark_config(con, "spark.sql.ansi.enabled")
    expect_true(spark_disconnect(con))
    sent <- sent_deadlines(fake)
    expect_identical(
      names(sent),
      c(
        "Config", "AnalyzePlan", "ExecutePlan", "ReleaseExecute", "AnalyzePlan",
        "ExecutePlan", "ReleaseExecute", "Config", "ReleaseSession"
      )
    )
    # A unary call gets the connection's seconds, the ReleaseSession of
    # spark_disconnect() included; a stream, none; a release, which is best
    # effort, at most 5 s.
    for (i in seq_along(sent)) {
      want <- switch(names(sent)[[i]],
        ExecutePlan = NULL,
        ReleaseExecute = min(d, 5),
        d
      )
      expect_identical(sent[[i]], want, label = sprintf("deadline %s, call %d (%s)", d, i, names(sent)[[i]]))
    }
  }
})

test_that("an empty user_id or user_agent in the string is refused as the argument is, and an empty SPARK_CONNECT_USER_AGENT is unset (#144)", {
  fake <- local_fake_spark()
  for (part in c("user_id", "user_agent")) {
    for (value in c("", "%20", "%20%20")) {
      url <- sprintf("sc://fake.invalid/;%s=%s", part, value)
      # Refused whatever the argument says, as every part of the string is.
      for (args in list(list(), stats::setNames(list("zuspark"), part))) {
        err <- condition_of(do.call(spark_connect, c(list(url), args)))
        expect_s3_class(err, "zuspark_url_error")
        expect_identical(err$part, part, label = paste(url, length(args)))
      }
    }
  }
  expect_identical(fake$methods, character())

  # Unset, as an empty SPARK_USER is: the client type starts "zuspark".
  withr::local_envvar(SPARK_CONNECT_USER_AGENT = "")
  con <- fake_connect()
  expect_match(fake$requests[[1]]$client_type, "^zuspark zuspark/")
  close_connection(con)
})

test_that("only NULL and NA unset a setting; NaN and list(NA) are refused (#144)", {
  fake <- local_fake_spark()
  con <- fake_connect()
  unset <- list(NULL, NA, NA_character_, NA_integer_, NA_real_)
  for (v in unset) {
    from <- length(fake$requests) + 1L
    spark_config(con, a.b = v)
    sent <- fake$requests[-seq_len(from - 1L)]
    expect_identical(sent[[2]]$operation$unset$keys, "a.b", label = deparse(v))
  }
  refused <- list(NaN, list(NA), list(NULL), NA_real_ + 0i, c(NA, NA), Inf)
  for (v in refused) {
    from <- length(fake$requests)
    expect_error(spark_config(con, a.b = v), class = "zuspark_error")
    expect_identical(length(fake$requests), from, label = deparse(v))
  }
  close_connection(con)
})

test_that("the server's version is read from its leading major.minor.patch, straddling 3.5.0 (#144, #118)", {
  accepted <- c("3.5.0", "3.5.1", "3.5.0-SNAPSHOT", "3.5.0.dev0", "4.0.0.", "4.0", "3.10.0", "4.2.1")
  refused <- c("3.4.9", "3.4.99", "3.4", "3", "4", "", "x", "v4.2.1", ".3.5.0")
  for (v in accepted) {
    fake <- local_fake_spark(hooks = version_hook(v))
    con <- fake_connect()
    expect_identical(spark_version(con), v)
    close_connection(con)
  }
  for (v in refused) {
    fake <- local_fake_spark(hooks = version_hook(v))
    err <- condition_of(fake_connect())
    expect_s3_class(err, "zuspark_version_error")
    expect_identical(err$version, v, label = v)
    # The session Config made is released.
    expect_identical(fake$methods, c("Config", "AnalyzePlan", "ReleaseSession"), label = v)
  }
})

test_that("a session id of the wrong length is a url error with one message, on every route (#144)", {
  id <- fixture_session_id("connect")
  fake <- local_fake_spark()
  for (bad in list(c(id, id), character(), NA_character_, 1)) {
    for (route in c("spark_connect", "spark_connect_databricks")) {
      err <- condition_of(if (route == "spark_connect") {
        spark_connect("sc://fake.invalid", session_id = bad)
      } else {
        spark_connect_databricks("dbc-1.cloud.databricks.com", "dapi-x", session_id = bad)
      })
      label <- paste(route, deparse(bad))
      expect_s3_class(err, "zuspark_url_error")
      expect_identical(err$part, "session_id", label = label)
      expect_length(conditionMessage(err), 1L)
    }
  }
  expect_identical(fake$methods, character())
})

test_that("an infinite deadline is refused before anything is sent, on every route (#144)", {
  fake <- local_fake_spark()
  routes <- deadline_routes()
  for (route in names(routes)) {
    for (d in c(Inf, -Inf)) {
      err <- condition_of(routes[[route]](d))
      expect_s3_class(err, "zuspark_url_error")
      expect_identical(err$part, "deadline", label = paste(route, d))
    }
  }
  expect_identical(fake$methods, character())
})
