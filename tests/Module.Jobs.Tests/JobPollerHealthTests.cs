using Microsoft.Extensions.Time.Testing;

namespace Cdax.Jobs.Tests;

public sealed class JobPollerHealthTests
{
    private static async Task WaitAsync(Func<bool> done)
    {
        for (var i = 0; i < 200 && !done(); i++)
            await Task.Delay(10);
        Assert.True(done());
    }

    [Fact]
    public void Before_the_first_poll_the_reading_says_not_polled_yet()
    {
        var poller = new JobPoller(new FakeJobStore(), [], new FakeTimeProvider());

        var reading = poller.ReadHealth();

        Assert.Equal(JobsPollerState.NotPolledYet, reading.State);
        Assert.Null(reading.LastGoodPollAt);
    }

    [Fact]
    public async Task A_good_poll_reads_polling_and_goes_stalled_when_the_loop_stops_ticking()
    {
        var clock = new FakeTimeProvider();
        var poller = new JobPoller(new FakeJobStore(), [], clock, new JobPollerOptions { PollInterval = TimeSpan.FromSeconds(5) });
        using var cts = new CancellationTokenSource();
        var run = poller.RunAsync(cts.Token);
        await WaitAsync(() => poller.LastGoodPollAt is not null);

        Assert.Equal(JobsPollerState.Polling, poller.ReadHealth().State);

        cts.Cancel();
        await run;
        clock.Advance(TimeSpan.FromSeconds(16));
        Assert.Equal(JobsPollerState.Stalled, poller.ReadHealth().State);
    }

    [Fact]
    public async Task A_poll_that_fails_outside_a_job_reads_failing_with_a_count_and_no_message()
    {
        var poller = new JobPoller(new ThrowingStore(), [], new FakeTimeProvider());
        using var cts = new CancellationTokenSource();
        var run = poller.RunAsync(cts.Token);
        await WaitAsync(() => poller.ConsecutivePollFailures > 0);
        cts.Cancel();
        await run;

        var reading = poller.ReadHealth();

        Assert.Equal(JobsPollerState.Failing, reading.State);
        Assert.True(reading.ConsecutiveFailures >= 1);
        Assert.DoesNotContain("secret", reading.ToString(), StringComparison.Ordinal);
    }

    private sealed class ThrowingStore : IJobStore
    {
        public Task<long?> EnqueueAsync(string kind, string payloadJson, DateTimeOffset? runAt = null, string? dedupeKey = null, CancellationToken ct = default) => throw new InvalidOperationException("secret");

        public Task<int> FailExhaustedAsync(int maxAttempts, CancellationToken ct = default) => throw new InvalidOperationException("secret");

        public Task<IReadOnlyList<JobRecord>> ClaimDueAsync(string owner, TimeSpan lease, int batchSize, IReadOnlyCollection<long> excludeIds, CancellationToken ct = default) => throw new InvalidOperationException("secret");

        public Task<bool> ExtendLeaseAsync(long id, string owner, TimeSpan lease, CancellationToken ct = default) => throw new InvalidOperationException("secret");

        public Task<bool> CompleteAsync(long id, string owner, CancellationToken ct = default) => throw new InvalidOperationException("secret");

        public Task<bool> FailAsync(long id, string owner, int maxAttempts, TimeSpan retryDelay, string errorMessage, CancellationToken ct = default) => throw new InvalidOperationException("secret");

        public Task<JobState?> GetAsync(long id, CancellationToken ct = default) => throw new InvalidOperationException("secret");
    }
}
