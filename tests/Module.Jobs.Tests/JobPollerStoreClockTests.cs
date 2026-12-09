using Microsoft.Extensions.Time.Testing;

namespace Cdax.Jobs.Tests;

public sealed class JobPollerStoreClockTests
{
    private sealed class Noop(string kind) : IJobHandler
    {
        public string Kind { get; } = kind;

        public Task HandleAsync(JobRecord job, CancellationToken ct) => Task.CompletedTask;
    }

    [Fact]
    public async Task Recurring_buckets_are_planned_from_the_store_clock_not_the_host_clock()
    {
        // A host clock ten years ahead of the store would date the bucket in the future and no recurring job would run.
        var store = new FakeJobStore { StoreNow = new DateTimeOffset(2026, 12, 9, 12, 0, 30, TimeSpan.Zero) };
        var host = new FakeTimeProvider(store.StoreNow.Value.AddDays(3650));
        var job = new RecurringJob("clock", TimeSpan.FromMinutes(1));
        var poller = new JobPoller(store, [new Noop("clock")], host, recurring: new RecurringJobScheduler(store, [job]));

        await poller.PollOnceAsync(TestContext.Current.CancellationToken);

        var expected = RecurringJobPlan.Plan(job, store.StoreNow.Value);
        Assert.Null(await store.EnqueueAsync("clock", "{}", dedupeKey: expected.DedupeKey, ct: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_store_without_a_clock_leaves_the_host_time_provider_in_charge()
    {
        var store = new FakeJobStore();
        var host = new FakeTimeProvider(new DateTimeOffset(2026, 12, 9, 12, 0, 30, TimeSpan.Zero));
        var job = new RecurringJob("clock", TimeSpan.FromMinutes(1));
        var poller = new JobPoller(store, [new Noop("clock")], host, recurring: new RecurringJobScheduler(store, [job]));

        await poller.PollOnceAsync(TestContext.Current.CancellationToken);

        var expected = RecurringJobPlan.Plan(job, host.GetUtcNow());
        Assert.Null(await store.EnqueueAsync("clock", "{}", dedupeKey: expected.DedupeKey, ct: TestContext.Current.CancellationToken));
    }
}
