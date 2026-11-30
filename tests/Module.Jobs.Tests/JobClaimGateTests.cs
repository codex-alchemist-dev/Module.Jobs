using Microsoft.Extensions.Time.Testing;

namespace Cdax.Jobs.Tests;

public sealed class JobClaimGateTests
{
    private sealed class Handler(Action onRun) : IJobHandler
    {
        public string Kind => "demo";
        public Task HandleAsync(JobRecord job, CancellationToken ct)
        {
            onRun();
            return Task.CompletedTask;
        }
    }

    private sealed class Gate(Func<bool> open) : IJobClaimGate
    {
        public ValueTask<bool> MayClaimAsync(CancellationToken ct) => ValueTask.FromResult(open());
    }

    private sealed class ThrowingGate : IJobClaimGate
    {
        public ValueTask<bool> MayClaimAsync(CancellationToken ct) => throw new InvalidOperationException("gate down");
    }

    [Fact]
    public async Task A_closed_gate_claims_nothing_and_the_job_waits_until_it_opens()
    {
        bool open = false;
        int ran = 0;
        var store = new FakeJobStore();
        var poller = new JobPoller(store, [new Handler(() => ran++)], new FakeTimeProvider(), claimGates: [new Gate(() => open)]);
        var id = (await store.EnqueueAsync("demo", "{}"))!.Value;

        Assert.Equal(0, await poller.PollOnceAsync(TestContext.Current.CancellationToken));
        Assert.Equal(0, ran);
        Assert.Equal("queued", (await store.GetAsync(id, TestContext.Current.CancellationToken))!.State);

        open = true;
        Assert.Equal(1, await poller.PollOnceAsync(TestContext.Current.CancellationToken));
        Assert.Equal(1, ran);
    }

    [Fact]
    public async Task Every_gate_must_allow()
    {
        var store = new FakeJobStore();
        var poller = new JobPoller(store, [new Handler(() => { })], new FakeTimeProvider(), claimGates: [new Gate(() => true), new Gate(() => false)]);
        await store.EnqueueAsync("demo", "{}");

        Assert.Equal(0, await poller.PollOnceAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_gate_that_throws_holds_the_pass_and_the_poll_counts_as_failed()
    {
        var store = new FakeJobStore();
        var poller = new JobPoller(store, [new Handler(() => { })], new FakeTimeProvider(), claimGates: [new ThrowingGate()]);
        await store.EnqueueAsync("demo", "{}");
        using var cts = new CancellationTokenSource();
        var run = poller.RunAsync(cts.Token);
        for (var i = 0; i < 200 && poller.ConsecutivePollFailures == 0; i++)
            await Task.Delay(10, TestContext.Current.CancellationToken);
        cts.Cancel();
        await run;

        Assert.True(poller.ConsecutivePollFailures >= 1);
    }

    [Fact]
    public async Task No_gates_changes_nothing()
    {
        int ran = 0;
        var store = new FakeJobStore();
        var poller = new JobPoller(store, [new Handler(() => ran++)], new FakeTimeProvider());
        await store.EnqueueAsync("demo", "{}");

        Assert.Equal(1, await poller.PollOnceAsync(TestContext.Current.CancellationToken));
        Assert.Equal(1, ran);
    }
}
