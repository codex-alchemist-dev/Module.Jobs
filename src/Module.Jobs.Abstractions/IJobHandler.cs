namespace Cdax.Jobs;

/// <summary>Runs one kind of background job. Handlers must be idempotent: a job whose lease expired is run again.</summary>
public interface IJobHandler
{
    /// <summary>The <c>job.kind</c> this handler serves. Each kind has exactly one handler.</summary>
    string Kind { get; }

    /// <summary>Runs the job. Throwing marks the attempt failed and schedules a retry (or fails the job for good).</summary>
    Task HandleAsync(JobRecord job, CancellationToken ct);

    /// <summary>
    /// The longest one run may take. When it passes, the poller cancels the handler's token, stops renewing the lease, records a
    /// failed attempt with the reason <c>timeout</c> and moves on, even if the handler ignores the cancellation. Null uses
    /// <c>JobPollerOptions.DefaultHandlerTimeout</c>.
    /// </summary>
    TimeSpan? Timeout => null;
}
