namespace Cdax.Jobs;

/// <summary>
/// Claims due jobs and runs their handlers (doc 03, "Background jobs"). <see cref="PollOnceAsync"/> does one pass;
/// <see cref="RunAsync"/> polls on <see cref="JobPollerOptions.PollInterval"/> using the injected clock, so tests drive it
/// with a fake clock. Job due times and leases still use database time (see <see cref="IJobStore"/>).
/// </summary>
public sealed class JobPoller
{
    private readonly IJobStore _store;
    private readonly Dictionary<string, IJobHandler> _handlers;
    private readonly TimeProvider _time;
    private readonly RecurringJobScheduler? _recurring;
    private readonly IJobClaimGate[] _gates;
    private int _hungHandlers;

    public JobPoller(
        IJobStore store,
        IEnumerable<IJobHandler> handlers,
        TimeProvider time,
        JobPollerOptions? options = null,
        RecurringJobScheduler? recurring = null,
        IEnumerable<IJobClaimGate>? claimGates = null)
    {
        _gates = claimGates is null ? [] : [.. claimGates];
        _store = store;
        _time = time;
        _recurring = recurring;
        Options = options ?? new JobPollerOptions();
        Options.Validate();
        _handlers = new Dictionary<string, IJobHandler>(StringComparer.Ordinal);
        foreach (var handler in handlers)
        {
            if (!_handlers.TryAdd(handler.Kind, handler))
                throw new ArgumentException($"More than one job handler is registered for kind '{handler.Kind}'.", nameof(handlers));
        }
    }

    /// <summary>The options this poller runs with.</summary>
    public JobPollerOptions Options { get; }

    /// <summary>This poller's lease owner. Each poller instance gets its own, so a restarted host never reclaims its old leases.</summary>
    public string Owner { get; } = Guid.CreateVersion7().ToString();

    /// <summary>When the last poll finished without a failure outside a job, or null before the first good poll.</summary>
    public DateTimeOffset? LastGoodPollAt { get; private set; }

    /// <summary>Polls in a row that failed outside a job. Zero after a good poll.</summary>
    public int ConsecutivePollFailures { get; private set; }

    /// <summary>The message from the last poll that failed outside a job (for example, the database was unreachable). Null after a good poll.</summary>
    public string? LastPollError { get; private set; }

    /// <summary>
    /// Runs one pass: fails exhausted leases, then claims and runs due jobs, up to <see cref="JobPollerOptions.BatchSize"/>, with at
    /// most <see cref="JobPollerOptions.MaxConcurrency"/> running at once (default 1: one after another). Each job is claimed only
    /// when a worker is free to start it, so a lease never ticks away while earlier jobs run.
    /// Returns the number claimed; when an <see cref="IJobClaimGate"/> denies, nothing is claimed and the result is zero.
    /// </summary>
    public async Task<int> PollOnceAsync(CancellationToken ct = default)
    {
        if (_recurring is not null)
            await _recurring.EnqueueDueAsync(
                await _store.DatabaseNowAsync(ct).ConfigureAwait(false) ?? _time.GetUtcNow(), ct).ConfigureAwait(false);

        await _store.FailExhaustedAsync(Options.MaxAttempts, ct).ConfigureAwait(false);
        foreach (var gate in _gates)
        {
            if (!await gate.MayClaimAsync(ct).ConfigureAwait(false))
                return 0;
        }

        // A job that failed and is due again at once is left for the next poll, as when the whole batch was claimed up front.
        var ran = new List<long>();
        var claimLock = new SemaphoreSlim(1, 1);
        var workers = new Task[Options.MaxConcurrency];
        for (var i = 0; i < workers.Length; i++)
            workers[i] = WorkAsync(ran, claimLock, ct);
        await Task.WhenAll(workers).ConfigureAwait(false);
        return ran.Count;
    }

    private async Task WorkAsync(List<long> ran, SemaphoreSlim claimLock, CancellationToken ct)
    {
        while (true)
        {
            JobRecord job;
            await claimLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                if (ran.Count >= Options.BatchSize)
                    return;
                var claimed = await _store.ClaimDueAsync(Owner, Options.LeaseDuration, 1, ran, ct).ConfigureAwait(false);
                if (claimed.Count == 0)
                    return;
                job = claimed[0];
                ran.Add(job.Id);
            }
            finally
            {
                claimLock.Release();
            }

            if (ct.IsCancellationRequested)
            {
                // The host stopped between the claim and the handler: give the job back rather than let it sit out its lease
                // and lose an attempt. A job whose handler is running keeps its lease, as a handler stopped mid-way may be half done.
                await ReleaseUnstartedAsync(job.Id).ConfigureAwait(false);
                ct.ThrowIfCancellationRequested();
            }

            await RunOneAsync(job, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Polls until <paramref name="ct"/> is cancelled. Polls immediately, then once per interval. A failed poll is recorded in
    /// <see cref="LastPollError"/> and retried at the next tick; it does not stop the loop.
    /// </summary>
    public async Task RunAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(Options.PollInterval, _time);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await PollOnceAsync(ct).ConfigureAwait(false);
                LastPollError = null;
                ConsecutivePollFailures = 0;
                LastGoodPollAt = _time.GetUtcNow();
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                LastPollError = ex.Message;
                ConsecutivePollFailures++;
            }

            try
            {
                await timer.WaitForNextTickAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
        }
    }

    /// <summary>
    /// A read of the poller's own state, with no I/O, for a health contract (it never reads the database, so it is safe on a liveness
    /// budget). A poller is <see cref="JobsPollerState.Stalled"/> when no good poll has finished within three poll intervals.
    /// </summary>
    public JobsPollerReading ReadHealth()
    {
        DateTimeOffset now = _time.GetUtcNow();
        JobsPollerState state;
        if (ConsecutivePollFailures > 0)
            state = JobsPollerState.Failing;
        else if (LastGoodPollAt is not { } last)
            state = JobsPollerState.NotPolledYet;
        else
            state = now - last > Options.PollInterval * 3 ? JobsPollerState.Stalled : JobsPollerState.Polling;

        var hung = Volatile.Read(ref _hungHandlers);
        if (state == JobsPollerState.Polling && hung > 0)
            state = JobsPollerState.Degraded;
        return new JobsPollerReading(state, LastGoodPollAt, ConsecutivePollFailures, hung);
    }

    private async Task ReleaseUnstartedAsync(long id)
    {
        try
        {
            await _store.ReleaseUnstartedAsync(Owner, [id], CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Best effort: if the store is unreachable the lease simply runs out and the job is reclaimed.
            LastPollError = $"releasing unstarted job {id} failed: {ex.Message}";
        }
    }

    private async Task RunOneAsync(JobRecord job, CancellationToken ct)
    {
        if (!_handlers.TryGetValue(job.Kind, out var handler))
        {
            // Retried like any failure: another host may run a newer build that serves this kind.
            await FailAsync(job, $"no job handler is registered for kind '{job.Kind}'", ct).ConfigureAwait(false);
            return;
        }

        // The lease is renewed while the handler runs, so a long job is not reclaimed and run a second time. If a renewal
        // finds the lease gone, the handler's token is cancelled: another poller owns the job now.
        using var handlerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        using var renewStop = new CancellationTokenSource();
        var renewal = RenewLeaseAsync(job.Id, handlerCts, renewStop.Token);
        var timeout = handler.Timeout ?? Options.DefaultHandlerTimeout;
        try
        {
            var run = handler.HandleAsync(job, handlerCts.Token);
            if (timeout is { } limit && !await FinishesWithinAsync(run, limit, ct).ConfigureAwait(false))
            {
                // Over time: cancel the handler, stop renewing so the lease can lapse, and move on even if it ignores the token.
                await handlerCts.CancelAsync().ConfigureAwait(false);
                await StopRenewalAsync(renewal, renewStop).ConfigureAwait(false);
                Interlocked.Increment(ref _hungHandlers);
                _ = run.ContinueWith(_ => Interlocked.Decrement(ref _hungHandlers), CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                await FailAsync(job, $"timeout: handler for kind '{job.Kind}' ran longer than {limit}", ct).ConfigureAwait(false);
                return;
            }

            await run.ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            await StopRenewalAsync(renewal, renewStop).ConfigureAwait(false);
            await FailAsync(job, $"{ex.GetType().Name}: {ex.Message}", ct).ConfigureAwait(false);
            return;
        }
        catch
        {
            await StopRenewalAsync(renewal, renewStop).ConfigureAwait(false);
            throw;
        }

        await StopRenewalAsync(renewal, renewStop).ConfigureAwait(false);

        // A false return means the lease was lost while the handler ran; the job is then claimable again and will be retried.
        await _store.CompleteAsync(job.Id, Owner, ct).ConfigureAwait(false);
    }

    /// <summary>True when the task ended (any way) within the limit; false when the limit passed first. Host stop throws.</summary>
    private async Task<bool> FinishesWithinAsync(Task run, TimeSpan limit, CancellationToken ct)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var delay = Task.Delay(limit, _time, stop.Token);
        var first = await Task.WhenAny(run, delay).ConfigureAwait(false);
        if (first == run)
        {
            await stop.CancelAsync().ConfigureAwait(false);
            return true;
        }

        ct.ThrowIfCancellationRequested();
        return false;
    }

    private static async Task StopRenewalAsync(Task renewal, CancellationTokenSource renewStop)
    {
        await renewStop.CancelAsync().ConfigureAwait(false);
        await renewal.ConfigureAwait(false);
    }

    /// <summary>Extends the lease every third of the lease duration until stopped. A failed renewal is retried at the next tick.</summary>
    private async Task RenewLeaseAsync(long id, CancellationTokenSource handlerCts, CancellationToken stop)
    {
        using var timer = new PeriodicTimer(Options.LeaseDuration / 3, _time);
        try
        {
            while (await timer.WaitForNextTickAsync(stop).ConfigureAwait(false))
            {
                try
                {
                    if (!await _store.ExtendLeaseAsync(id, Owner, Options.LeaseDuration, stop).ConfigureAwait(false))
                    {
                        await handlerCts.CancelAsync().ConfigureAwait(false);
                        return;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    LastPollError = $"lease renewal for job {id} failed: {ex.Message}";
                }
            }
        }
        catch (OperationCanceledException)
        {
            // The handler finished.
        }
    }

    private Task<bool> FailAsync(JobRecord job, string error, CancellationToken ct) =>
        _store.FailAsync(job.Id, Owner, Options.MaxAttempts, Options.RetryDelayFor(job.Attempts), error, ct);
}
