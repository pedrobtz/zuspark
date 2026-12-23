# The connection string (design §7.1). PySpark's four INVALID_CONNECT_URL
# messages, from DefaultChannelBuilder at v4.2.1, are the test cases.

test_that("PySpark's four connection-string errors are reproduced", {
  expect_error(
    parse_spark_url("http://localhost:15002"),
    "The URL must start with 'sc://'. Please update the URL to follow the correct format, e.g., 'sc://hostname:port'.",
    fixed = TRUE,
    class = "zuspark_url_error"
  )
  expect_error(
    parse_spark_url("sc://localhost:15002/path"),
    "The path component '/path' must be empty. Please update the URL to follow the correct format, e.g., 'sc://hostname:port'.",
    fixed = TRUE,
    class = "zuspark_url_error"
  )
  expect_error(
    parse_spark_url("sc://localhost/;token"),
    "Parameter 'token' should be provided as a key-value pair separated by an equal sign (=). Please update the parameter to follow the correct format, e.g., 'key=value'.",
    fixed = TRUE,
    class = "zuspark_url_error"
  )
  expect_error(
    parse_spark_url("sc://:15002"),
    "Hostname is missing in the URL: 'sc://:15002'. Please update the URL to follow the correct format, e.g., 'sc://hostname:port'.",
    fixed = TRUE,
    class = "zuspark_url_error"
  )
})

test_that("a url error names the part that failed", {
  cnd <- tryCatch(parse_spark_url("sc://localhost/x"), error = identity)
  expect_s3_class(cnd, "zuspark_error")
  expect_identical(cnd$part, "path")
  cnd <- tryCatch(parse_spark_url("sc://localhost:http"), error = identity)
  expect_identical(cnd$part, "port")
})

test_that("host and port take PySpark's defaults", {
  u <- parse_spark_url("sc://localhost")
  expect_identical(u$host, "localhost")
  expect_identical(u$port, 15002L)
  expect_identical(u$url, "http://localhost:15002")
  expect_false(u$tls)

  u <- parse_spark_url("sc://spark.example.com:443/")
  expect_identical(u$port, 443L)
  expect_identical(u$url, "http://spark.example.com:443")
})

test_that("an IPv6 host stays bracketed", {
  u <- parse_spark_url("sc://[::1]:15003")
  expect_identical(u$host, "[::1]")
  expect_identical(u$url, "http://[::1]:15003")
})

test_that("parameters are split on ';', percent-decoded and case-sensitive", {
  u <- parse_spark_url("sc://h/;user_id=a%20b;User_Id=c;x-extra=1%3B2")
  expect_identical(u$user_id, "a b")
  expect_identical(u$headers, c(User_Id = "c", `x-extra` = "1;2"))
})

test_that("reserved parameters never become headers; the rest all do", {
  u <- parse_spark_url(paste0(
    "sc://h/;token=t;use_ssl=false;user_id=u;user_agent=a;",
    "session_id=0b3e1c3a-8a0b-4e0b-9a8c-1f2d3e4f5a6b;",
    "grpc_max_message_size=1024;grpc_keepalive_enabled=true;",
    "grpc_keepalive_time_ms=1000;grpc_keepalive_timeout_ms=500;",
    "grpc_keepalive_without_calls=false;x-databricks-cluster-id=c1"
  ))
  expect_identical(u$headers, c(`x-databricks-cluster-id` = "c1"))
  expect_identical(u$max_message, 1024)
  expect_identical(u$keepalive$time, 1)
  expect_identical(u$keepalive$timeout, 0.5)
})

test_that("a token turns TLS on, except on localhost without use_ssl", {
  expect_true(parse_spark_url("sc://h/;token=t")$tls)
  expect_true(parse_spark_url("sc://h/;use_ssl=true")$tls)
  expect_true(parse_spark_url("sc://h/;use_ssl=TRUE")$tls)
  expect_identical(parse_spark_url("sc://h/;token=t")$url, "https://h:15002")
  # PySpark uses local channel credentials here: no TLS, token still sent.
  u <- parse_spark_url("sc://localhost/;token=t")
  expect_false(u$tls)
  expect_identical(u$token, "t")
  expect_true(parse_spark_url("sc://localhost/;token=t;use_ssl=true")$tls)
})

test_that("the token falls back to SPARK_CONNECT_AUTHENTICATE_TOKEN", {
  withr::local_envvar(SPARK_CONNECT_AUTHENTICATE_TOKEN = "from-env")
  expect_identical(parse_spark_url("sc://h")$token, "from-env")
  expect_identical(parse_spark_url("sc://h/;token=t")$token, "t")
})

test_that("session_id must be a UUID, and is sent as written", {
  expect_error(
    parse_spark_url("sc://h/;session_id=not-a-uuid"),
    class = "zuspark_url_error"
  )
  # Python's uuid.UUID(x, version = 4) rewrites the version bits rather than
  # checking them, so PySpark accepts any well-formed UUID; so does zuspark.
  id <- "0B3E1C3A-8A0B-1E0B-9A8C-1F2D3E4F5A6B"
  expect_identical(parse_spark_url(paste0("sc://h/;session_id=", id))$session_id, id)
})

test_that("a missing host is reported against the string as given", {
  # PySpark's message quotes its http:// rewrite; zuspark quotes the input.
  expect_error(parse_spark_url("sc://"), "'sc://'", class = "zuspark_url_error")
})

test_that("a parameter with two equal signs is not a key-value pair", {
  # Only the key is quoted: the value may be a credential.
  expect_error(parse_spark_url("sc://h/;a=b=c"), "Parameter 'a' ", class = "zuspark_url_error")
})

test_that("a parameter is a pair only with exactly one '=', as PySpark splits it (#129)", {
  # PySpark's p.split("=") and len(kv) != 2, run on DefaultChannelBuilder
  # 4.2.1: any value with '=' is refused, so 'token=abc=' and
  # 'token=abc==' get the same answer, and so does an empty piece.
  for (bad in c("k=a=", "k=a==", "k==", "token=abc=", "token=abc==", "a=1;", ";a=1", "a=1;;b=2")) {
    err <- condition_of(parse_spark_url(paste0("sc://h/;", bad)))
    expect_s3_class(err, "zuspark_url_error")
    expect_identical(err$part, "parameter", label = bad)
  }
  expect_identical(parse_spark_url("sc://h/;k=")$headers, c(k = ""))
  expect_identical(parse_spark_url("sc://h/;k=a%3D")$headers, c(k = "a="))
  # PySpark takes '=v' as a parameter with an empty name; no header can
  # have one, so zuspark refuses it.
  expect_error(parse_spark_url("sc://h/;=v"), class = "zuspark_url_error")
  # `...` percent-encodes '=', so a padded token given there is kept.
  expect_identical(parse_spark_url(append_url_params("sc://h", list(token = "abc=")))$token, "abc=")
})

test_that("parse errors never print the token", {
  # A base64 token with padding has '=' in it.
  err <- tryCatch(parse_spark_url("sc://host/;token=c2VjcmV0=="), error = identity)
  expect_s3_class(err, "zuspark_url_error")
  expect_false(grepl("c2VjcmV0", conditionMessage(err), fixed = TRUE))
  expect_match(conditionMessage(err), "Parameter 'token' ", fixed = TRUE)

  err <- tryCatch(parse_spark_url("sc://:15002/;token=SECRET123"), error = identity)
  expect_s3_class(err, "zuspark_url_error")
  expect_false(grepl("SECRET123", conditionMessage(err), fixed = TRUE))
  expect_match(conditionMessage(err), "'sc://:15002/;token=<redacted>'", fixed = TRUE)
})

test_that("redaction drops user information up to the last '@', as the parser does (#132)", {
  urls <- c(
    "sc://u:pw;sec@h.example/", "sc://u:pw@sec@host/", "sc://u:pw:sec@host:15002/;token=t",
    "sc://u:pw%40sec@host/", "sc://u:pw=sec@host/;x-a=1", "sc://u:pw;sec=1@host",
    "sc://u:pw@sec@host?x=1#y", "sc://@host/", "sc://u@[::1]:15003/"
  )
  for (url in urls) {
    printed <- redact_url(url)
    expect_false(grepl("pw|sec", printed), label = printed)
    expect_identical(parse_spark_url(printed)$host, parse_spark_url(url)$host, label = url)
    expect_identical(parse_spark_url(printed)$port, parse_spark_url(url)$port, label = url)
  }
  # An '@' after the authority is not user information.
  expect_identical(redact_url("sc://host/;x-a=b@c"), "sc://host/;x-a=<redacted>")
  expect_identical(redact_url("sc://host/;user_id=me@corp"), "sc://host/;user_id=me@corp")
})

test_that("a numeric parameter must be a number", {
  expect_error(
    parse_spark_url("sc://h/;grpc_max_message_size=big"),
    class = "zuspark_url_error"
  )
})

test_that("an invalid percent-escape is refused, not silently changed", {
  for (bad in c("sc://h/;token=%zz", "sc://h/;x-key=a%2", "sc://h/;x-key=%00")) {
    err <- tryCatch(parse_spark_url(bad), error = identity)
    expect_s3_class(err, "zuspark_url_error")
    expect_identical(err$part, "parameter")
  }
  expect_identical(parse_spark_url("sc://h/;x-key=a%20b")$headers[["x-key"]], "a b")
})

test_that("an empty token is refused", {
  err <- tryCatch(parse_spark_url("sc://h/;token="), error = identity)
  expect_s3_class(err, "zuspark_url_error")
  expect_identical(err$part, "token")
})

test_that("grpc_max_message_size is a whole number of bytes from 1 to 2^32 - 1 (#103, #121)", {
  size <- function(v) parse_spark_url(paste0("sc://h/;grpc_max_message_size=", v))$max_message
  for (v in c("1", "4294967294", "4294967295")) {
    expect_identical(size(v), as.numeric(v))
  }
  for (v in c("0", "4294967296", "5000000000", "1.5", "-1", "1e400")) {
    err <- condition_of(size(v))
    expect_s3_class(err, "zuspark_url_error")
    expect_identical(err$part, "parameter", label = v)
  }
  # The bound reaches zugrpc's channel unchanged.
  got <- connect_channel("sc://fixture.invalid/;grpc_max_message_size=4294967295")
  expect_identical(got$ch$max_message, 4294967295)
  close_connection(got$con)
})

test_that("keepalive times are whole milliseconds from 1 to 2^31 - 1, even with keepalive off (#103, #121)", {
  for (key in c("grpc_keepalive_time_ms", "grpc_keepalive_timeout_ms")) {
    field <- if (key == "grpc_keepalive_time_ms") "time" else "timeout"
    keepalive <- function(v, extra = "") {
      parse_spark_url(sprintf("sc://h/;%s=%s%s", key, v, extra))$keepalive
    }
    expect_identical(keepalive("1")[[field]], 0.001)
    expect_identical(keepalive("2147483647")[[field]], 2147483.647)
    for (v in c("0.999", "0", "1.5", "2147483648", "1e300")) {
      for (extra in c("", ";grpc_keepalive_enabled=false")) {
        err <- condition_of(keepalive(v, extra))
        expect_s3_class(err, "zuspark_url_error")
        expect_identical(err$part, "parameter", label = paste(key, v, extra))
      }
    }
    expect_null(keepalive("1", ";grpc_keepalive_enabled=false"))
  }
  # Both bounds reach zugrpc's connection pool, in milliseconds.
  got <- connect_channel("sc://fixture.invalid/;grpc_keepalive_time_ms=1;grpc_keepalive_timeout_ms=2147483647")
  expect_identical(got$ch$client$pool$keepalive_time_ms, 1L)
  expect_identical(got$ch$client$pool$keepalive_timeout_ms, 2147483647L)
  close_connection(got$con)
})

test_that("the port is 1 to 65535, read as Python reads it (#119)", {
  # Python's urlparse().port at 3.12 takes ASCII digits, leading zeros
  # included, from 0 to 65535 (the #110 corpus holds PySpark's answers).
  # zugrpc refuses port 0, which can't be connected to, so zuspark does too.
  port <- function(p) parse_spark_url(paste0("sc://h:", p))$port
  ok <- c("1" = 1L, "2" = 2L, "65534" = 65534L, "65535" = 65535L, "00015002" = 15002L, "000000000000000000065535" = 65535L)
  for (p in names(ok)) {
    expect_identical(port(p), ok[[p]], label = p)
  }
  for (p in c("0", "00", "65536", "65537", "99999999999999999999", "-1", "1.5", " 1", "x", "\u0661")) {
    err <- condition_of(port(p))
    expect_s3_class(err, "zuspark_url_error")
    expect_identical(err$part, "port", label = p)
  }
  # The bounds reach zugrpc's channel, and 0 never does.
  for (url in c("sc://fixture.invalid:65535", "sc://fixture.invalid:1", "sc://[::1]:65535")) {
    got <- connect_channel(url)
    expect_identical(got$ch$origin, sub("^sc", "http", url))
    close_connection(got$con)
  }
  err <- condition_of(connect_channel("sc://fixture.invalid:0"))
  expect_s3_class(err, "zuspark_url_error")
  expect_false(inherits(err, "zugrpc_error"))
})

test_that("sc:// strings are read as PySpark's DefaultChannelBuilder 4.2.1 reads them (#110)", {
  rows <- pyspark_urls()
  expect_gt(nrow(rows), 200L)
  expect_true(all(rows$pyspark == "4.2.1"))
  prefix <- "PySparkValueError: [INVALID_CONNECT_URL] Invalid URL for Spark Connect: "
  differs <- matrix(FALSE, nrow(rows), nrow(pyspark_url_differences))
  for (i in seq_len(nrow(rows))) {
    r <- rows[i, ]
    label <- r$url
    z <- tryCatch(zuspark_reads(r$url), error = identity)
    refused <- nzchar(r$error) || identical(r$session_id, "ERROR") || identical(r$user_agent_ok, "FALSE")
    if (refused) {
      expect_s3_class(z, "zuspark_url_error")
      # The scheme and path messages are PySpark's, word for word.
      if (inherits(z, "condition") && grepl("The URL must start with|The path component", r$error)) {
        expect_identical(paste0(prefix, conditionMessage(z)), r$error, label = label)
      }
      next
    }
    differs[i, ] <- vapply(pyspark_url_differences$pattern, grepl, logical(1), x = r$url, perl = TRUE)
    if (any(differs[i, ])) {
      expect_s3_class(z, "zuspark_url_error")
      expect_identical(z$part, pyspark_url_differences$part[differs[i, ]][[1L]], label = label)
      next
    }
    expect_false(inherits(z, "error"), label = paste(label, if (inherits(z, "error")) conditionMessage(z)))
    if (inherits(z, "error")) next
    na <- function(x) x %||% NA_character_
    expect_identical(z$host, r$host, label = label)
    expect_identical(z$port, as.integer(r$port), label = label)
    # PySpark's channel is TLS when secure, except to localhost without
    # use_ssl, where it uses local credentials.
    tls <- r$secure == "TRUE" && !(r$host == "localhost" && r$use_ssl != "TRUE")
    expect_identical(z$tls, tls, label = label)
    expect_identical(na(z$token), r$token, label = label)
    expect_identical(na(z$user_id), r$user_id, label = label)
    expect_identical(na(z$session_id), r$session_id, label = label)
    # zuspark also reserves the gRPC keys, as Spark 4.3.0 does (design §7.1).
    headers <- corpus_metadata(r$metadata)
    headers <- headers[!names(headers) %in% spark_url_reserved]
    expect_identical(unname(z$headers), unname(headers), label = label)
    expect_identical(names(z$headers) %||% character(), names(headers), label = label)
  }
  # Each difference is one PySpark makes, and the list holds no stale one.
  expect_true(all(colSums(differs) > 0L), label = paste(pyspark_url_differences$pattern[colSums(differs) == 0L], collapse = ", "))
})
