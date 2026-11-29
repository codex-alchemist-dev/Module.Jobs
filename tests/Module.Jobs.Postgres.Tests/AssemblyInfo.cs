// The Postgres tests share one table, so they must not run in parallel.
[assembly: Xunit.CollectionBehavior(DisableTestParallelization = true)]
