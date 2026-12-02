using Cdax.Jobs;
using Microsoft.Extensions.Time.Testing;

namespace Cdax.Jobs.Tests;

public sealed class JobPollerStopTests
{
    private sealed class Handler : IJobHandler
    {
        public string Kind => "demo";
        public int Runs { get; private set; }
        public Task HandleAsync(JobRecord job, CancellationToken ct)
        {
            Runs++;
            return Task.CompletedTask;
        }
    }

    /// <summary>Delegates to a store but stops the host right after a claim, so the job is claimed and never started.</summary>
    private sealed class StopAfterClaimStore(FakeJobStore inner, CancellationTokenSource cts) : IJobStore
    {
        public Task<long?> EnqueueAsync(string kind, string payloadJson, DateTimeOffset? runAt = null, string? dedupeKey = null, CancellationToken ct = default) =>
            inner.EnqueueAsync(kind, payloadJson, runAt, dedupeKey, ct);

        public Task<int> FailExhaustedAsync(int maxAttempts, CancellationToken ct = default) => inner.FailExhaustedAsync(maxAttempts, ct);

        public async Task<IReadOnlyList<JobRecord>> ClaimDueAsync(string owner, TimeSpan lease, int batchSize, IReadOnlyCollection<long> excludeIds, CancellationToken ct = default)
        {
            var claimed = await inner.ClaimDueAsync(owner, lease, batchSize, excludeIds, ct);
            await cts.CancelAsync();
            return claimed;
        }

        public Task<bool> ExtendLeaseAsync(long id, string owner, TimeSpan lease, CancellationToken ct = default) => inner.ExtendLeaseAsync(id, owner, lease, ct);

        public Task<bool> CompleteAsync(long id, string owner, CancellationToken ct = default) => inner.CompleteAsync(id, owner, ct);

        public Task<bool> FailAsync(long id, string owner, int maxAttempts, TimeSpan retryDelay, string errorMessage, CancellationToken ct = default) =>
            inner.FailAsync(id, owner, maxAttempts, retryDelay, errorMessage, ct);

        public Task<int> ReleaseUnstartedAsync(string owner, IReadOnlyCollection<long> ids, CancellationToken ct = default) =>
            inner.ReleaseUnstartedAsync(owner, ids, ct);

        public Task<JobState?> GetAsync(long id, CancellationToken ct = default) => inner.GetAsync(id, ct);
    }

    [Fact]
    public async Task A_stop_between_claim_and_run_gives_the_job_back_without_spending_an_attempt()
    {
        var fake = new FakeJobStore();
        using var cts = new CancellationTokenSource();
        var handler = new Handler();
        var poller = new JobPoller(new StopAfterClaimStore(fake, cts), [handler], new FakeTimeProvider());
        var id = (await fake.EnqueueAsync("demo", "{}"))!.Value;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => poller.PollOnceAsync(cts.Token));

        Assert.Equal(0, handler.Runs);
        var state = (await fake.GetAsync(id))!;
        Assert.Equal(("queued", 0, null), (state.State, state.Attempts, state.LeaseOwner));
        Assert.Equal(id, Assert.Single(await fake.ClaimDueAsync("next-host", TimeSpan.FromMinutes(1), 10, [])).Id);
    }

    [Fact]
    public async Task A_store_without_release_support_keeps_the_old_behaviour()
    {
        var fake = new FakeJobStore();
        IJobStore store = new NoReleaseStore(fake);
        Assert.Equal(0, await store.ReleaseUnstartedAsync("x", [1]));
    }

    private sealed class NoReleaseStore(FakeJobStore inner) : IJobStore
    {
        public Task<long?> EnqueueAsync(string kind, string payloadJson, DateTimeOffset? runAt = null, string? dedupeKey = null, CancellationToken ct = default) => inner.EnqueueAsync(kind, payloadJson, runAt, dedupeKey, ct);
        public Task<int> FailExhaustedAsync(int maxAttempts, CancellationToken ct = default) => inner.FailExhaustedAsync(maxAttempts, ct);
        public Task<IReadOnlyList<JobRecord>> ClaimDueAsync(string owner, TimeSpan lease, int batchSize, IReadOnlyCollection<long> excludeIds, CancellationToken ct = default) => inner.ClaimDueAsync(owner, lease, batchSize, excludeIds, ct);
        public Task<bool> ExtendLeaseAsync(long id, string owner, TimeSpan lease, CancellationToken ct = default) => inner.ExtendLeaseAsync(id, owner, lease, ct);
        public Task<bool> CompleteAsync(long id, string owner, CancellationToken ct = default) => inner.CompleteAsync(id, owner, ct);
        public Task<bool> FailAsync(long id, string owner, int maxAttempts, TimeSpan retryDelay, string errorMessage, CancellationToken ct = default) => inner.FailAsync(id, owner, maxAttempts, retryDelay, errorMessage, ct);
        public Task<JobState?> GetAsync(long id, CancellationToken ct = default) => inner.GetAsync(id, ct);
    }
}
