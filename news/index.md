# Changelog

## zuspark (development version)

- [`spark_connect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)
  opens a session on a Spark Connect server from an `sc://` connection
  string, by default `SPARK_REMOTE`, with PySpark’s parameters: `token`,
  `use_ssl`, `user_id`, `user_agent`, `session_id`, the gRPC message
  size and keepalive, and any other parameter sent as a header. Servers
  older than Spark 3.5.0 are refused.
  [`spark_disconnect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)
  releases the session.

- [`spark_sql()`](https://pedrobtz.github.io/zuspark/reference/spark_sql.md)
  runs a statement on the server. A command (DDL, DML, `SET`, `SHOW`)
  runs at once and returns its rows as a data frame; a query returns a
  `zuspark_query`, which
  [`spark_collect()`](https://pedrobtz.github.io/zuspark/reference/spark_collect.md)
  turns into a data frame and
  [`spark_fetch()`](https://pedrobtz.github.io/zuspark/reference/spark_collect.md)
  into a ‘zuarrow’ Arrow stream, running it afresh each time.
  [`spark_execute()`](https://pedrobtz.github.io/zuspark/reference/spark_sql.md)
  runs a statement for its effect. Results the server cuts into several
  streams are reattached, every row arriving once, and consumed results
  are released as they are read.

- [`spark_driver()`](https://pedrobtz.github.io/zuspark/reference/spark_driver.md)
  makes a Spark Connect session a DBI connection, with
  `DBI::dbConnect(spark_driver(), url)`, so that
  [`dbGetQuery()`](https://dbi.r-dbi.org/reference/dbGetQuery.html),
  [`dbListTables()`](https://dbi.r-dbi.org/reference/dbListTables.html),
  [`dbWriteTable()`](https://dbi.r-dbi.org/reference/dbWriteTable.html)
  and the rest work, and dbplyr translates `dplyr` pipelines to Spark
  SQL with its own Spark backend:
  [`tbl()`](https://dplyr.tidyverse.org/reference/tbl.html),
  [`collect()`](https://dplyr.tidyverse.org/reference/compute.html),
  [`copy_to()`](https://dplyr.tidyverse.org/reference/copy_to.html) and
  [`compute()`](https://dplyr.tidyverse.org/reference/compute.html).
  DBI, dbplyr and dplyr are optional.

- [`spark_schema()`](https://pedrobtz.github.io/zuspark/reference/spark_schema.md)
  gives a query’s schema, as Spark’s types, without running it.

- Results reach R as ‘zuarrow’ converts the Arrow the server sends. A
  `BIGINT` beyond 2^53, a `DECIMAL` or an interval is an error by
  default; `lossy = "character"` in
  [`spark_collect()`](https://pedrobtz.github.io/zuspark/reference/spark_collect.md)
  gives its exact text and `lossy = "allow"` a widened value. With zuint
  loaded, which registers an exact int64 with zuarrow, a `BIGINT` is a
  `zu_int64` whatever its size.

- [`spark_config()`](https://pedrobtz.github.io/zuspark/reference/spark_config.md)
  reads every setting of the session, reads named ones, sets and unsets
  them, returning the previous values so that they can be restored.

- [`spark_version()`](https://pedrobtz.github.io/zuspark/reference/spark_version.md)
  and
  [`spark_session_id()`](https://pedrobtz.github.io/zuspark/reference/spark_version.md)
  report the server’s Spark version and the session’s client and server
  ids.
  [`zuspark_info()`](https://pedrobtz.github.io/zuspark/reference/zuspark_info.md)
  reports the versions zuspark was built with.

- A Spark error is a `zuspark_sql_error` carrying Spark’s error class,
  SQLSTATE, message parameters and exception classes;
  [`spark_error_details()`](https://pedrobtz.github.io/zuspark/reference/spark_error_details.md)
  fetches its full cause chain and stack trace. Other failed calls are
  `zuspark_rpc_error`.

- [`spark_connect_databricks()`](https://pedrobtz.github.io/zuspark/reference/spark_connect_databricks.md)
  connects to a Databricks workspace, on serverless compute by default
  or on a cluster given by `cluster_id`, from `DATABRICKS_HOST` and
  `DATABRICKS_TOKEN`. The “Connect to Databricks” article shows how,
  including Databricks Free Edition.

- [`spark_connect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)
  accepts a `session_id` with attributes, such as a
  [`zuid::uuid()`](https://pedrobtz.github.io/zuid/reference/uuid.html),
  instead of failing every session check.

- Arrow data from the server that zuarrow refuses as malformed, over its
  limits or that does not decompress is a `zuspark_protocol_error`;
  before, only malformed data was.

- A connection, query or Spark error saved with
  [`saveRDS()`](https://rdrr.io/r/base/readRDS.html) or sent to another
  process (callr, future, mirai, targets) no longer carries the bearer
  token: the gRPC channel stays in the R session that opened it (#26).

- A statement whose result is complete is no longer reported as failed
  when the release that follows it fails; a failed release could invite
  running an `INSERT` twice (#27).

- [`spark_config()`](https://pedrobtz.github.io/zuspark/reference/spark_config.md)
  and
  [`spark_connect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)’s
  `...` send numbers in full: `100000` was sent as `1e+05`, which Spark
  refuses. `NA` and non-finite values are refused (#28).

- [`spark_error_details()`](https://pedrobtz.github.io/zuspark/reference/spark_error_details.md)
  raises an error when the server no longer holds the details, instead
  of returning a blank entry (#29).

- Every invalid argument to
  [`spark_connect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)
  is a `zuspark_url_error` naming the part: `user_id`, `user_agent`,
  `deadline`, header names and values, and keepalive and message sizes
  (#30).

- A connection-string value with an invalid percent-escape, and an empty
  `token=`, are refused instead of being silently changed (#31).

- An R interrupt during any call is a `zuspark_interrupt_error`; only an
  interrupt while a query’s result is read also stops the job on the
  server. When that Interrupt call itself fails, the error says so
  instead of reporting the operation as finished (#33, \#55).

- [`spark_interrupt()`](https://pedrobtz.github.io/zuspark/reference/spark_interrupt.md)
  refuses a query of another connection (#35).

- A printed connection or query hides every parameter sent as a header,
  and any user name and password before the host, not only `token`
  (#36).

- A connect that fails after the session was made, or refuses a server
  older than Spark 3.5, releases that session on the server (#37).

- An abandoned read cancels its stream, a failed release during a read
  no longer fails a query, and a cut before a reattach’s first response
  is reattached again (#32, \#34).

- [`spark_disconnect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)
  refuses an `allow_reconnect` that is not `TRUE` or `FALSE` (#38).

- A malformed connection string’s error never prints a token: the
  missing-host message redacts it, and a malformed parameter is named by
  its key only (#25).

- The bearer token, and an `authorization` header, go to zugrpc as call
  credentials rather than channel headers, which zugrpc now refuses;
  they are sent only over TLS or to the loopback host (#163).

- DBI and dbplyr write a `$` in a string as `\u0024`, so Spark’s
  `${...}` variable substitution cannot rewrite a value, and refuse an
  identifier containing `${` (#124, \#125). `integer64` values are
  written exactly whether or not bit64 is loaded (#126). List columns
  that are not raw vectors, matrix and data frame columns are refused
  before anything is sent, POSIXlt is written as an instant (#127,
  \#151), `-0` keeps its sign and DECIMAL `field.types` get exact digits
  (#143).

- The connection string is read as PySpark 4.2.1 reads it: `...`
  parameters and the token survive a `?` or `#` (#128), a value with `=`
  is refused (#129), a printed URL never shows a password (#132), the
  port is 1 to 65535 (#119) and the user agent’s 2048-character limit is
  counted as PySpark counts it (#117). Anything zugrpc would refuse
  (message sizes, keepalive times, repeated or reserved headers, a token
  that is not printable ASCII) is a `zuspark_url_error` (#103, \#121).
  `headers` lists are never renamed or coerced (#131).

- Numbers are sent as the shortest text that reads back, whatever
  `OutDec`, `scipen` or `digits` say (#104), and non-ASCII text arrives
  as UTF-8 in any locale (#133).

- Reading a result stops at ResultComplete (#135); a failed release
  after it no longer fails the query unless the session is gone (#134).
  Three reattaches cut without a new response end an execution, and a
  stream that ends cleanly is not a stall (#136, \#149). Responses sent
  again after a reattach are skipped (#152), each batch’s row count is
  checked (#153), and a SQL result of another kind is refused (#154).

- An interrupt at any step of a read stops the job on the server (#137),
  and the Interrupt call and every release take at most 5 seconds (#139,
  \#147). `deadline` is a number of seconds; a date-time or a non-finite
  value is refused (#139, \#144).

- A server restart is a `zuspark_session_error` on every path, and
  [`spark_disconnect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)
  still returns `TRUE` (#155). Error parameters are parsed exactly,
  [`{}`](https://rdrr.io/r/base/Paren.html) giving `character(0)`
  (#130), and malformed error answers or Arrow data holding a second
  stream are zuspark errors (#148).

- A forked child no longer releases its parent’s session, and copies of
  a connection share its disconnect (#138, \#141). An interrupt during
  [`spark_connect()`](https://pedrobtz.github.io/zuspark/reference/spark_connect.md)
  closes the channel and releases the session (#113).

- Saved queries and errors no longer carry the last DBI result’s rows
  (#140).
  [`dbDisconnect()`](https://dbi.r-dbi.org/reference/dbDisconnect.html)
  warns of an open result and invalidates it, and a failed
  [`dbSendQuery()`](https://dbi.r-dbi.org/reference/dbSendQuery.html)
  leaves the open result open (#146). A failed re-run reports no rows or
  metrics of the run before it (#145). `dbFetch(n = NA)` fetches
  everything, and
  [`dbGetInfo()`](https://dbi.r-dbi.org/reference/dbGetInfo.html) gives
  `host` and `port` (#111).

- A query prints its row count in full (#142). Server versions such as
  `3.5.0.dev0` and `4.0` are accepted (#144).
  [`spark_config()`](https://pedrobtz.github.io/zuspark/reference/spark_config.md)
  refuses `NaN` and `list(NA)` rather than unsetting, and
  `dbConnect(con =)` refuses arguments it would ignore (#144). A large
  DBI write warns with a `zuspark_write_warning` (#122).

- An R interrupt while a query runs cancels it and stops the job on the
  server (`zuspark_interrupt_error`);
  [`spark_interrupt()`](https://pedrobtz.github.io/zuspark/reference/spark_interrupt.md)
  stops every operation of the session, or one.

- Errors are conditions inheriting from `zuspark_error`:
  `zuspark_url_error` for a malformed connection string,
  `zuspark_version_error` for a server too old, and
  `zuspark_session_error` for a session that was released or that the
  server lost, and `zuspark_protocol_error` for a response that
  contradicts the protocol.

- zuspark ships the Spark Connect protocol definitions of Apache Spark
  4.2.1 as a compiled descriptor set. It has no compiled code of its
  own.
