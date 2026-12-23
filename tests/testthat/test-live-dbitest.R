# DBItest's cases only Spark can answer (#111): types, quoting round trips
# and tables, dbitest_live_only in helper-dbitest.R, less dbitest_skips.
# The rest run through the fake in test-dbitest.R. live.yaml installs
# DBItest, so this never skips there. Spark reads 1.5 as a DECIMAL, which
# DBI users read with `zuspark.lossy = "allow"` (?spark_driver).

test_that("live: zuspark passes DBItest's cases that need Spark (#111)", {
  skip_if_not_installed("DBItest")
  remote <- live_remote()
  withr::local_options(zuspark.lossy = "allow")
  dbitest_run(dbitest_context(remote), dbitest_live_cases())
})
