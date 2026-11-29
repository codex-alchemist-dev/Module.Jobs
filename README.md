# Module.Jobs

A background job queue with leases, retries and recurring jobs. Standalone: it needs only .NET 11, and the Postgres store
is an optional provider.

| Project | Contents | Dependencies |
|---|---|---|
| `Module.Jobs.Abstractions` | `IJobHandler`, `IJobStore`, `JobRecord`, `RecurringJob` | none |
| `Module.Jobs` | `JobPoller`, `JobPollerOptions`, `RecurringJobScheduler`, `RecurringJobPlan` | Abstractions |
| `Module.Jobs.DependencyInjection` | `AddModuleJobs()` and the hosted poller service | Microsoft.Extensions.Hosting |
| `Module.Jobs.Postgres` | `PostgresJobStore` and migration `0001_job.sql` | Npgsql |

Build and test: `dotnet test Module.Jobs.slnx`. The Postgres tests run only when `MODULE_JOBS_TEST_PG` holds a connection
string; otherwise they are skipped.

Licence: AGPL-3.0-only. Copyright The Bazaar Authors.
