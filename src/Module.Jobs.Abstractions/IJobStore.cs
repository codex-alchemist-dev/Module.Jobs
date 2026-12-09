namespace Cdax.Jobs;

/// <summary>
/// Durable job queue storage. A provider (for example <c>Cdax.Jobs.Postgres</c>) implements it. Every lease and due time is
/// judged by the store's own clock, so pollers on different hosts agree on when a job is due.
/// </summary>
public interface IJobStore
{
    /// <summary>Adds a job. Returns its id, or null when <paramref name="dedupeKey"/> was used before (the earlier job wins).</summary>
    Task<long?> EnqueueAsync(string kind, string payloadJson, DateTimeOffset? runAt = null, string? dedupeKey = null, CancellationToken ct = default);

    /// <summary>Marks expired leases that have used every attempt as failed. Returns how many jobs were failed.</summary>
    Task<int> FailExhaustedAsync(int maxAttempts, CancellationToken ct = default);

    /// <summary>Claims up to <paramref name="batchSize"/> due jobs, skipping <paramref name="excludeIds"/>. Each claim takes a lease and counts as one attempt.</summary>
    Task<IReadOnlyList<JobRecord>> ClaimDueAsync(string owner, TimeSpan lease, int batchSize, IReadOnlyCollection<long> excludeIds, CancellationToken ct = default);

    /// <summary>Pushes a running job's lease out. Returns false when the job is no longer running under <paramref name="owner"/>.</summary>
    Task<bool> ExtendLeaseAsync(long id, string owner, TimeSpan lease, CancellationToken ct = default);

    /// <summary>Marks a claimed job succeeded. Returns false when the lease is no longer held by <paramref name="owner"/>.</summary>
    Task<bool> CompleteAsync(long id, string owner, CancellationToken ct = default);

    /// <summary>Records a failed attempt: queued again after <paramref name="retryDelay"/>, or failed once attempts reach <paramref name="maxAttempts"/>.</summary>
    Task<bool> FailAsync(long id, string owner, int maxAttempts, TimeSpan retryDelay, string errorMessage, CancellationToken ct = default);

    /// <summary>
    /// Gives back jobs <paramref name="owner"/> claimed but never started (the host is stopping): they are queued again at once and the
    /// claim does not count as an attempt. Jobs the owner no longer holds are left alone. Returns how many were released. The default
    /// releases nothing, so a store written before this member existed keeps its old behaviour (the lease just runs out).
    /// </summary>
    Task<int> ReleaseUnstartedAsync(string owner, IReadOnlyCollection<long> ids, CancellationToken ct = default) => Task.FromResult(0);

    /// <summary>
    /// The store's own clock, which the poller uses to plan recurring-job buckets so a host clock that is ahead, behind or stepped
    /// cannot postpone or replay them. Null means the store has no clock of its own and the poller uses its time provider; the
    /// default is null, so a store written before this member existed keeps its old behaviour.
    /// </summary>
    Task<DateTimeOffset?> DatabaseNowAsync(CancellationToken ct = default) => Task.FromResult<DateTimeOffset?>(null);

    /// <summary>Reads one job, or null when it does not exist.</summary>
    Task<JobState?> GetAsync(long id, CancellationToken ct = default);
}

/// <summary>A job row as stored, for inspection.</summary>
public sealed record JobState(string State, int Attempts, string? LeaseOwner, string? LastError, DateTimeOffset RunAt);
