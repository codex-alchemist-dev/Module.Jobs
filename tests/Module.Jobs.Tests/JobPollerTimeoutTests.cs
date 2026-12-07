using Microsoft.Extensions.Time.Testing;

namespace Cdax.Jobs.Tests;

public sealed class JobPollerTimeoutTests
{
    private sealed class Handler(string kind, Func<JobRecord, CancellationToken, Task> body, TimeSpan? timeout = null) : IJobHandler
    {
        public string Kind { get; } = kind;
        public TimeSpan? Timeout { get; } = timeout;
        public Task HandleAsync(JobRecord job, CancellationToken ct) => body(job, ct);
    }

    private sealed class CountingStore(FakeJobStore inner) : IJobStore
    {
        public int Extends;
        public Task<long?> EnqueueAsync(string kind, string payloadJson, DateTimeOffset? runAt = null, string? dedupeKey = null, CancellationToken ct = default) => inner.EnqueueAsync(kind, payloadJson, runAt, dedupeKey, ct);
        public Task<int> FailExhaustedAsync(int maxAttempts, CancellationToken ct = default) => inner.FailExhaustedAsync(maxAttempts, ct);
        public Task<IReadOnlyList<JobRecord>> ClaimDueAsync(string owner, TimeSpan lease, int batchSize, IReadOnlyCollection<long> excludeIds, CancellationToken ct = default) => inner.ClaimDueAsync(owner, lease, batchSize, excludeIds, ct);
        public Task<bool> ExtendLeaseAsync(long id, string owner, TimeSpan lease, CancellationToken ct = default)
        {
            Interlocked.Increment(ref Extends);
            return inner.ExtendLeaseAsync(id, owner, lease, ct);
        }

        public Task<bool> CompleteAsync(long id, string owner, CancellationToken ct = default) => inner.CompleteAsync(id, owner, ct);
        public Task<bool> FailAsync(long id, string owner, int maxAttempts, TimeSpan retryDelay, string errorMessage, CancellationToken ct = default) => inner.FailAsync(id, owner, maxAttempts, retryDelay, errorMessage, ct);
        public Task<int> ReleaseUnstartedAsync(string owner, IReadOnlyCollection<long> ids, CancellationToken ct = default) => inner.ReleaseUnstartedAsync(owner, ids, ct);
        public Task<JobState?> GetAsync(long id, CancellationToken ct = default) => inner.GetAsync(id, ct);
    }

    private static async Task WaitAsync(Func<bool> done)
    {
        for (var i = 0; i < 300 && !done(); i++)
            await Task.Delay(10);
        Assert.True(done());
    }

    private static readonly JobPollerOptions _opts = new() { RetryBaseDelay = TimeSpan.Zero, DefaultHandlerTimeout = TimeSpan.FromSeconds(10), MaxAttempts = 3 };

    [Fact]
    public async Task A_hung_handler_times_out_and_the_next_job_runs()
    {
        var clock = new FakeTimeProvider();
        var store = new FakeJobStore();
        var tcsNever = new TaskCompletionSource();
        var sawCancel = false;
        var okRan = false;
        var poller = new JobPoller(store, [
            new Handler("hung", async (_, ct) => { ct.Register(() => sawCancel = true); await tcsNever.Task; }),
            new Handler("ok", (_, _) => { okRan = true; return Task.CompletedTask; }),
        ], clock, _opts);
        var hung = (await store.EnqueueAsync("hung", "{}"))!.Value;
        var ok = (await store.EnqueueAsync("ok", "{}"))!.Value;

        var poll = poller.PollOnceAsync();
        await Task.Delay(50);
        Assert.False(poll.IsCompleted);
        clock.Advance(TimeSpan.FromSeconds(11));
        await poll.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(sawCancel);
        Assert.True(okRan);
        Assert.Equal("succeeded", (await store.GetAsync(ok))!.State);
        var state = (await store.GetAsync(hung))!;
        Assert.Equal("queued", state.State);
        Assert.StartsWith("timeout", state.LastError);
        Assert.Equal(JobsPollerState.NotPolledYet, poller.ReadHealth().State);
        Assert.Equal(1, poller.ReadHealth().HungHandlers);

        tcsNever.SetResult();
        await WaitAsync(() => poller.ReadHealth().HungHandlers == 0);
    }

    [Fact]
    public async Task A_handler_declared_timeout_beats_the_default_and_a_hung_handler_reads_degraded()
    {
        var clock = new FakeTimeProvider();
        var store = new FakeJobStore();
        var never = new TaskCompletionSource();
        var poller = new JobPoller(store, [new Handler("hung", (_, _) => never.Task, TimeSpan.FromSeconds(2))], clock, _opts with { DefaultHandlerTimeout = null, PollInterval = TimeSpan.FromSeconds(5) });
        await store.EnqueueAsync("hung", "{}");
        using var cts = new CancellationTokenSource();
        var run = poller.RunAsync(cts.Token);
        await Task.Delay(50);
        clock.Advance(TimeSpan.FromSeconds(3));
        await WaitAsync(() => poller.LastGoodPollAt is not null);

        Assert.Equal(JobsPollerState.Degraded, poller.ReadHealth().State);
        cts.Cancel();
        await run;
        never.SetResult();
    }

    [Fact]
    public async Task Lease_renewal_stops_at_the_timeout()
    {
        var clock = new FakeTimeProvider();
        var fake = new FakeJobStore();
        var store = new CountingStore(fake);
        var never = new TaskCompletionSource();
        var poller = new JobPoller(store, [new Handler("hung", (_, _) => never.Task)], clock,
            _opts with { LeaseDuration = TimeSpan.FromSeconds(3), DefaultHandlerTimeout = TimeSpan.FromSeconds(10) });
        await fake.EnqueueAsync("hung", "{}");

        var poll = poller.PollOnceAsync();
        await Task.Delay(50);
        for (var i = 0; i < 12; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(5);
        }

        await poll.WaitAsync(TimeSpan.FromSeconds(5));
        var atTimeout = Volatile.Read(ref store.Extends);
        Assert.True(atTimeout > 0);
        clock.Advance(TimeSpan.FromSeconds(30));
        await Task.Delay(50);
        Assert.Equal(atTimeout, Volatile.Read(ref store.Extends));
        never.SetResult();
    }

    [Fact]
    public async Task A_failing_handler_still_retries_and_a_fast_one_is_not_timed_out()
    {
        var store = new FakeJobStore();
        var poller = new JobPoller(store, [
            new Handler("bad", (_, _) => throw new InvalidOperationException("boom")),
            new Handler("fast", (_, _) => Task.CompletedTask),
        ], new FakeTimeProvider(), _opts);
        var bad = (await store.EnqueueAsync("bad", "{}"))!.Value;
        var fast = (await store.EnqueueAsync("fast", "{}"))!.Value;

        await poller.PollOnceAsync();

        Assert.Contains("boom", (await store.GetAsync(bad))!.LastError);
        Assert.Equal("succeeded", (await store.GetAsync(fast))!.State);
        Assert.Equal(0, poller.ReadHealth().HungHandlers);
    }

    [Fact]
    public async Task With_concurrency_above_one_independent_jobs_run_in_parallel()
    {
        var store = new FakeJobStore();
        var running = 0;
        var peak = 0;
        var gate = new TaskCompletionSource();
        var poller = new JobPoller(store, [new Handler("p", async (_, ct) =>
        {
            var now = Interlocked.Increment(ref running);
            int seen;
            while ((seen = Volatile.Read(ref peak)) < now && Interlocked.CompareExchange(ref peak, now, seen) != seen) { }
            await gate.Task;
            Interlocked.Decrement(ref running);
        })], new FakeTimeProvider(), _opts with { MaxConcurrency = 3 });
        for (var i = 0; i < 3; i++)
            await store.EnqueueAsync("p", "{}");

        var poll = poller.PollOnceAsync();
        await WaitAsync(() => Volatile.Read(ref running) == 3);
        gate.SetResult();

        Assert.Equal(3, await poll.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(3, peak);
    }

    [Fact]
    public async Task The_default_concurrency_of_one_runs_jobs_one_after_another()
    {
        var store = new FakeJobStore();
        var running = 0;
        var peak = 0;
        var poller = new JobPoller(store, [new Handler("p", async (_, ct) =>
        {
            peak = Math.Max(peak, Interlocked.Increment(ref running));
            await Task.Delay(10, ct);
            Interlocked.Decrement(ref running);
        })], new FakeTimeProvider(), _opts);
        for (var i = 0; i < 3; i++)
            await store.EnqueueAsync("p", "{}");

        Assert.Equal(3, await poller.PollOnceAsync());
        Assert.Equal(1, peak);
    }

    [Fact]
    public void Options_reject_a_zero_concurrency_and_a_nonpositive_timeout()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new JobPoller(new FakeJobStore(), [], new FakeTimeProvider(), new JobPollerOptions { MaxConcurrency = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new JobPoller(new FakeJobStore(), [], new FakeTimeProvider(), new JobPollerOptions { DefaultHandlerTimeout = TimeSpan.Zero }));
    }
}
