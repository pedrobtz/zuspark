# Connect to a Spark Connect server

`spark_connect()` opens a session on a Spark Connect endpoint: it builds
the gRPC channel the connection string describes, proves it with one
`Config` call and one `SparkVersion` call, and refuses servers older
than Spark 3.5.0. `spark_disconnect()` releases the session on the
server and closes the channel.

## Usage

``` r
spark_connect(
  url = Sys.getenv("SPARK_REMOTE"),
  ...,
  user_id = NULL,
  session_id = NULL,
  user_agent = NULL,
  headers = NULL,
  deadline = NULL
)

spark_disconnect(con, allow_reconnect = FALSE)
```

## Arguments

- url:

  A connection string, `sc://host:port/;param=value;...`. It defaults to
  the `SPARK_REMOTE` environment variable. The default port is 15002.
  The reserved parameters are `token` (a bearer token; it turns TLS on,
  except to `localhost` without `use_ssl`), `use_ssl`, `user_id`,
  `user_agent`, `session_id`, `grpc_max_message_size`,
  `grpc_keepalive_enabled`, `grpc_keepalive_time_ms`,
  `grpc_keepalive_timeout_ms` and `grpc_keepalive_without_calls`
  (accepted and ignored, as PySpark does). Every other parameter is sent
  as a header on every call.

- ...:

  Named parameters added to those of `url`, before any query or
  fragment, such as `token = "..."`.

- user_id, session_id, user_agent:

  The user id sent with every call (by default the `user_id` parameter,
  then `SPARK_USER`, then `USER`), the session's id (a UUID; by default
  a new version 4 UUID), and the text that starts the client type the
  server logs (by default `SPARK_CONNECT_USER_AGENT`, then `"zuspark"`).
  Each takes precedence over the parameter of the same name in `url`.

- headers:

  Extra headers for every call, for names that are not valid in a URL: a
  named character vector, or a named list of single strings. A name may
  be given only once, in any case.

- deadline:

  A positive number of seconds that each call other than a query may
  take, counted afresh for each call. The default is 30. A date-time is
  refused. The best-effort calls zuspark makes to clean up, the releases
  of a result and the interrupt after an R interrupt, take at most 5
  seconds.

- con:

  A `zuspark_connection`.

- allow_reconnect:

  If `TRUE`, the server lets a later connection reuse this session's id.
  By default the id is retired with the session.

## Value

`spark_connect()` returns a `zuspark_connection`. `spark_disconnect()`
returns `TRUE` invisibly, also when the server had already lost the
session (after a restart, say) and in a forked child, or `FALSE` if
`spark_disconnect()` had already released it.

## Details

A copy of the connection, or of a query or error holding it, that
[`unserialize()`](https://rdrr.io/r/base/serialize.html) makes in the
same R session shares the connection's state: a release through either
is seen by both, and the session stays open while a copy in use remains.
A copy made in another R session can't reach the connection. A process
forked from the one that connected
([`parallel::mcparallel()`](https://rdrr.io/r/parallel/mcparallel.html),
say) may use the connection, but the session is its parent's: the child
never releases it, and `spark_disconnect()` there closes only the
child's view.

## Examples

``` r
con <- spark_connect()
con
#> <zuspark_connection> sc://127.0.0.1:15002 (Spark 4.2.1)
#>   session: 0d1afc80-51b4-4bb7-a1ba-012eea3c8f0a
spark_disconnect(con)
```
