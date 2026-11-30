namespace Cdax.Jobs;

/// <summary>
/// An optional capability of a job store: enqueue a job inside a caller's transaction, so the job exists if and only if the
/// caller's own writes commit (the outbox pattern). <typeparamref name="TTransaction"/> is the store's transaction type
/// (for the Postgres store, <c>NpgsqlTransaction</c>). The abstractions stay free of any database package.
/// </summary>
public interface ITransactionalJobStore<in TTransaction>
{
    /// <summary>
    /// Enqueues a job on <paramref name="transaction"/>. Same meaning as <see cref="IJobStore.EnqueueAsync"/>; the row is visible
    /// to pollers only after the transaction commits, and is discarded if it rolls back. Returns the job id, or null when
    /// <paramref name="dedupeKey"/> already exists.
    /// </summary>
    Task<long?> EnqueueAsync(TTransaction transaction, string kind, string payloadJson, DateTimeOffset? runAt = null, string? dedupeKey = null, CancellationToken ct = default);
}
