using System.Collections.Concurrent;
using Cdax.Jobs;

namespace Cdax.Jobs.Tests;

/// <summary>An in-memory <see cref="IJobStore"/> with queue, lease and dedupe rules close to the Postgres store.</summary>
public sealed class FakeJobStore : IJobStore
{
    private readonly ConcurrentDictionary<long, Row> _rows = new();
    private readonly ConcurrentDictionary<string, long> _dedupe = new(StringComparer.Ordinal);
    private long _nextId;

    private sealed class Row
    {
        public required long Id { get; init; }
        public required string Kind { get; init; }
        public string? DedupeKey { get; init; }
        public DateTimeOffset RunAt { get; set; }
        public string State { get; set; } = "queued";
        public string? LeaseOwner { get; set; }
        public int Attempts { get; set; }
        public string PayloadJson { get; init; } = "{}";
        public string? LastError { get; set; }
    }

    public Task<long?> EnqueueAsync(string kind, string payloadJson, DateTimeOffset? runAt = null, string? dedupeKey = null, CancellationToken ct = default)
    {
        if (dedupeKey is not null && _dedupe.ContainsKey(dedupeKey))
            return Task.FromResult<long?>(null);
        var id = Interlocked.Increment(ref _nextId);
        _rows[id] = new Row { Id = id, Kind = kind, DedupeKey = dedupeKey, PayloadJson = payloadJson, RunAt = runAt ?? DateTimeOffset.UtcNow };
        if (dedupeKey is not null)
            _dedupe[dedupeKey] = id;
        return Task.FromResult<long?>(id);
    }

    public Task<int> FailExhaustedAsync(int maxAttempts, CancellationToken ct = default) => Task.FromResult(0);

    public Task<IReadOnlyList<JobRecord>> ClaimDueAsync(string owner, TimeSpan lease, int batchSize, IReadOnlyCollection<long> excludeIds, CancellationToken ct = default)
    {
        var now = DateTimeOffset.UtcNow;
        var due = _rows.Values
            .Where(r => r.State == "queued" && r.RunAt <= now && !excludeIds.Contains(r.Id))
            .OrderBy(r => r.RunAt).ThenBy(r => r.Id)
            .Take(batchSize).ToList();
        foreach (var r in due)
        {
            r.State = "running";
            r.LeaseOwner = owner;
            r.Attempts++;
        }
        IReadOnlyList<JobRecord> claimed = due.Select(r => new JobRecord(r.Id, r.Kind, r.DedupeKey, r.Attempts, r.PayloadJson)).ToList();
        return Task.FromResult(claimed);
    }

    public Task<bool> ExtendLeaseAsync(long id, string owner, TimeSpan lease, CancellationToken ct = default) =>
        Task.FromResult(_rows.TryGetValue(id, out var r) && r.State == "running" && r.LeaseOwner == owner);

    public Task<bool> CompleteAsync(long id, string owner, CancellationToken ct = default)
    {
        if (!_rows.TryGetValue(id, out var r) || r.State != "running" || r.LeaseOwner != owner)
            return Task.FromResult(false);
        r.State = "succeeded";
        r.LeaseOwner = null;
        r.LastError = null;
        return Task.FromResult(true);
    }

    public Task<bool> FailAsync(long id, string owner, int maxAttempts, TimeSpan retryDelay, string errorMessage, CancellationToken ct = default)
    {
        if (!_rows.TryGetValue(id, out var r) || r.State != "running" || r.LeaseOwner != owner)
            return Task.FromResult(false);
        r.State = r.Attempts >= maxAttempts ? "failed" : "queued";
        r.RunAt = DateTimeOffset.UtcNow + retryDelay;
        r.LeaseOwner = null;
        r.LastError = errorMessage;
        return Task.FromResult(true);
    }

    public Task<int> ReleaseUnstartedAsync(string owner, IReadOnlyCollection<long> ids, CancellationToken ct = default)
    {
        var n = 0;
        foreach (var id in ids)
        {
            if (!_rows.TryGetValue(id, out var r) || r.State != "running" || r.LeaseOwner != owner)
                continue;
            r.State = "queued";
            r.LeaseOwner = null;
            r.Attempts = Math.Max(r.Attempts - 1, 0);
            n++;
        }

        return Task.FromResult(n);
    }

    /// <summary>The store's own clock; null (the default) means the poller falls back to its time provider.</summary>
    public DateTimeOffset? StoreNow { get; set; }

    public Task<DateTimeOffset?> DatabaseNowAsync(CancellationToken ct = default) => Task.FromResult(StoreNow);

    public Task<JobState?> GetAsync(long id, CancellationToken ct = default) =>
        Task.FromResult(_rows.TryGetValue(id, out var r)
            ? new JobState(r.State, r.Attempts, r.LeaseOwner, r.LastError, r.RunAt)
            : null);
}
