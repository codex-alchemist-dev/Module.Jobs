namespace Cdax.Jobs;

/// <summary>How the poller is doing, read from its own state without touching the database.</summary>
public enum JobsPollerState
{
    /// <summary>No poll has finished yet (the host just started).</summary>
    NotPolledYet,

    /// <summary>The last poll succeeded and is recent.</summary>
    Polling,

    /// <summary>The last poll failed outside a job (for example, the database is unreachable).</summary>
    Failing,

    /// <summary>No good poll has finished within three poll intervals, and none failed either: the loop is stuck or stopped.</summary>
    Stalled,

    /// <summary>Polling normally, but at least one handler ran past its timeout and has not returned (it ignored cancellation).</summary>
    Degraded,
}

/// <summary>A poller's health reading (<see cref="JobPoller.ReadHealth"/>). It carries no error text.</summary>
public sealed record JobsPollerReading(JobsPollerState State, DateTimeOffset? LastGoodPollAt, int ConsecutiveFailures, int HungHandlers = 0);
