namespace Cdax.Jobs;

/// <summary>
/// A check the poller makes before it claims any job. Any number may be registered; jobs are claimed only when every gate allows it, so a
/// module can hold all background work back (for example while an incident freezes risky changes) without the library knowing why. A held
/// poller still counts as polling: nothing is claimed, nothing fails, and the due jobs wait in the store and run when the gate opens. A gate
/// that throws holds the pass (fail closed) and the poll is recorded as failed.
/// </summary>
public interface IJobClaimGate
{
    /// <summary>Whether the poller may claim jobs in this pass.</summary>
    ValueTask<bool> MayClaimAsync(CancellationToken ct);
}
