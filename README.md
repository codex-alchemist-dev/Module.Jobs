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

## Usage

Register a handler for each job kind, then add the module to the host. The poller claims due jobs, runs the matching handler,
and retries failures with backoff.

```csharp
using Cdax.Jobs;
using Cdax.Jobs.Postgres;

// Handlers must be idempotent: a job whose lease expired runs again.
public sealed class ExportHandler : IJobHandler
{
    public string Kind => "export.run";

    public Task HandleAsync(JobRecord job, CancellationToken ct)
    {
        // job.PayloadJson holds the JSON the job was enqueued with.
        return Task.CompletedTask;
    }
}

services.AddSingleton<IJobStore>(sp => new PostgresJobStore(sp.GetRequiredService<NpgsqlDataSource>()));
services.AddSingleton<IJobHandler, ExportHandler>();
services.AddModuleJobs();
```

Enqueue work from anywhere that holds the store. A dedupe key makes a repeated enqueue a no-op, and the earlier job wins:

```csharp
long? id = await store.EnqueueAsync("export.run", """{"id":42}""", dedupeKey: "export:42", ct: ct);
// id is null when "export:42" was already enqueued.
```

Recurring jobs run once per interval bucket, whatever the number of hosts or polls:

```csharp
var nightly = new RecurringJob("retention.sweep", TimeSpan.FromHours(24));
var plan = RecurringJobPlan.Plan(nightly, DateTimeOffset.UtcNow);
// plan.DedupeKey is the same for every host that polls in the same bucket.
```

The poller plans recurring buckets from the store's own clock (`IJobStore.DatabaseNowAsync`, the database `now()` in the Postgres store), so a skewed host clock cannot postpone or replay them. A store that returns null falls back to the poller's `TimeProvider`.

A failure's error text is stored cut to 2000 characters without splitting a surrogate pair, with NUL and unpaired surrogates shown as U+FFFD, so a hostile exception message cannot make the failure report itself fail.

Job states: a claimed job holds a lease and counts one attempt. `FailAsync` re-queues it after `retryDelay` until
`maxAttempts`, then fails it for good. `FailExhaustedAsync` fails jobs whose leases expired after their last attempt.

When the host stops after a job was claimed but before its handler started, the poller calls
`IJobStore.ReleaseUnstartedAsync`: the job is queued again at once and the claim does not count as an attempt. A job whose
handler is running keeps its lease. The interface member has a default (releases nothing), so existing stores still compile.

Licence: AGPL-3.0-only. Copyright The Bazaar Authors.

## Hung handlers and concurrency

A handler may declare `IJobHandler.Timeout`; otherwise `JobPollerOptions.DefaultHandlerTimeout` (30 minutes, null for none)
applies. When it passes, the poller cancels the handler's token, stops renewing the lease, records a failed attempt whose
error starts with `timeout`, and moves on even if the handler ignores the token. `ReadHealth()` reports `Degraded` (with a
`HungHandlers` count) while such a handler has not returned. `JobPollerOptions.MaxConcurrency` (default 1, today's
one-at-a-time behaviour) runs that many jobs at once within a poll.
