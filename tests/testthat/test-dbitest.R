# The DBI specification, through DBItest (#111), run through the fake
# server (helper-fake-spark.R), so that it runs in R CMD check. Every case
# of DBItest's suites but Arrow runs here, except those dbitest_skips
# names (helper-dbitest.R), each with its reason, and those only Spark can
# answer (dbitest_live_only), which test-live-dbitest.R runs. The oracle is
# DBItest's own expectations.

test_that("zuspark passes DBItest's cases that need no SQL evaluated (#111)", {
  skip_if_not_installed("DBItest")
  local_fake_spark(rows = dbitest_rows, hooks = dbitest_hooks())
  ctx <- dbitest_context("sc://fake.invalid", user_id = "zuspark")
  dbitest_run(ctx, dbitest_fake_cases())
})

test_that("every skipped DBItest case has a reason and still does not pass (#111)", {
  skip_if_not_installed("DBItest")
  expect_true(all(nzchar(dbitest_skips)))
  expect_true(all(nzchar(dbitest_live_only)))
  expect_false(anyDuplicated(names(dbitest_skips)) > 0L)

  # Each pattern names a case, and every case is skipped or run somewhere.
  ns <- asNamespace("DBItest")
  suites <- paste0(
    "spec_",
    c(
      "getting_started",
      "driver",
      "connection",
      "result",
      "sql",
      "meta",
      "transaction",
      "compliance"
    )
  )
  cases <- unlist(lapply(suites, function(s) names(ns[[s]])))
  cases <- cases[nzchar(cases)]
  matches <- function(pattern) {
    grepl(paste0("^(?:", pattern, ")$"), cases, perl = TRUE)
  }
  for (pattern in c(names(dbitest_skips), names(dbitest_live_only))) {
    expect_true(any(matches(dbitest_any(pattern))), label = pattern)
  }
  run <- Reduce(
    `|`,
    lapply(c(dbitest_fake_cases(), dbitest_live_cases()), matches)
  )
  expect_identical(
    cases[!run & !matches(dbitest_any(names(dbitest_skips)))],
    character()
  )

  # Through the fake, the binding cases prove nothing either way: it does
  # not parse the statement, and those that expect an error pass on DBI's
  # own, there being no dbBind() method.
  local_fake_spark(rows = dbitest_rows, hooks = dbitest_hooks())
  ctx <- dbitest_context("sc://fake.invalid", user_id = "zuspark")
  for (pattern in grep(
    "bind_",
    names(dbitest_skips),
    fixed = TRUE,
    value = TRUE,
    invert = TRUE
  )) {
    got <- dbitest_outcomes(ctx, dbitest_any(pattern))
    expect_gt(nrow(got), 0L, label = pattern)
    expect_identical(
      got$test[!got$failed & !got$skipped],
      character(),
      label = pattern
    )
  }
})
