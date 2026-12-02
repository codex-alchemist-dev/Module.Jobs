using Cdax.Jobs;
using Microsoft.Extensions.Time.Testing;

namespace Cdax.Jobs.Tests;

public sealed class JobPollerInMemoryTests
{
    private sealed class Handler(string kind, Func<JobRecord, CancellationToken, Task> body) : IJobHandler
    {
        public string Kind { get; } = kind;
        public Task HandleAsync(JobRecord job, CancellationToken ct) => body(job, ct);
    }

    private static JobPollerOptions Immediate(int maxAttempts = 3) =>
        new() { RetryBaseDelay = TimeSpan.Zero, MaxAttempts = maxAttempts, PollInterval = TimeSpan.FromMilliseconds(10) };

    [Fact]
    public async Task A_successful_handler_completes_its_job()
    {
        var store = new FakeJobStore();
        var ran = 0;
        var poller = new JobPoller(store, [new Handler("demo", (_, _) => { ran++; return Task.CompletedTask; })], new FakeTimeProvider());
        var id = (await store.EnqueueAsync("demo", "{}"))!.Value;

        Assert.Equal(1, await poller.PollOnceAsync());
        Assert.Equal(1, ran);
        Assert.Equal("succeeded", (await store.GetAsync(id))!.State);
    }

    [Fact]
    public async Task A_throwing_handler_is_retried_then_failed_on_the_last_attempt()
    {
        var store = new FakeJobStore();
        var poller = new JobPoller(store, [new Handler("demo", (_, _) => throw new InvalidOperationException("boom"))], new FakeTimeProvider(), Immediate(maxAttempts: 2));
        var id = (await store.EnqueueAsync("demo", "{}"))!.Value;

        await poller.PollOnceAsync();
        Assert.Equal("queued", (await store.GetAsync(id))!.State);
        await poller.PollOnceAsync();
        var state = (await store.GetAsync(id))!;
        Assert.Equal("failed", state.State);
        Assert.Equal(2, state.Attempts);
        Assert.Contains("boom", state.LastError);
    }

    [Fact]
    public async Task A_job_with_no_handler_is_retried_and_then_failed()
    {
        var store = new FakeJobStore();
        var poller = new JobPoller(store, [], new FakeTimeProvider(), Immediate(maxAttempts: 1));
        var id = (await store.EnqueueAsync("unknown", "{}"))!.Value;

        await poller.PollOnceAsync();
        Assert.Equal("failed", (await store.GetAsync(id))!.State);
    }

    [Fact]
    public async Task A_duplicate_dedupe_key_is_ignored()
    {
        var store = new FakeJobStore();
        Assert.NotNull(await store.EnqueueAsync("demo", "{}", dedupeKey: "k"));
        Assert.Null(await store.EnqueueAsync("demo", "{}", dedupeKey: "k"));
    }

    [Fact]
    public async Task The_recurring_scheduler_adds_one_job_per_bucket()
    {
        var store = new FakeJobStore();
        var scheduler = new RecurringJobScheduler(store, [new RecurringJob("tick", TimeSpan.FromMinutes(1))]);
        var now = new DateTimeOffset(2026, 11, 29, 6, 0, 30, TimeSpan.Zero);

        Assert.Equal(1, await scheduler.EnqueueDueAsync(now));
        Assert.Equal(0, await scheduler.EnqueueDueAsync(now.AddSeconds(10)));
        Assert.Equal(1, await scheduler.EnqueueDueAsync(now.AddMinutes(1)));
    }

    [Fact]
    public async Task With_concurrency_jobs_in_one_pass_overlap_and_each_runs_once()
    {
        var store = new FakeJobStore();
        var running = 0;
        var peak = 0;
        var ran = 0;
        var gate = new TaskCompletionSource();
        var poller = new JobPoller(
            store,
            [new Handler("demo", async (_, ct) =>
            {
                var now = Interlocked.Increment(ref running);
                InterlockedMax(ref peak, now);
                Interlocked.Increment(ref ran);
                await gate.Task.WaitAsync(ct);
                Interlocked.Decrement(ref running);
            })],
            new FakeTimeProvider(),
            new JobPollerOptions { Concurrency = 3, BatchSize = 3, PollInterval = TimeSpan.FromMilliseconds(10) });
        for (var i = 0; i < 3; i++)
            await store.EnqueueAsync("demo", "{}");

        var pass = poller.PollOnceAsync();
        await Task.Delay(100);
        gate.SetResult();

        Assert.Equal(3, await pass);
        Assert.Equal(3, ran);
        Assert.Equal(3, peak);
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        do
        {
            seen = Volatile.Read(ref target);
        }
        while (value > seen && Interlocked.CompareExchange(ref target, value, seen) != seen);
    }

    [Fact]
    public void Concurrency_below_one_is_refused()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new JobPollerOptions { Concurrency = 0 }.Validate());
    }
}
