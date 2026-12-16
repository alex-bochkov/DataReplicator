using System.Collections.Concurrent;
using System.Threading.Channels;
using Npgsql;
using Microsoft.Extensions.Options;

namespace DataReplicator.Replication;

public enum PipelinePhase
{
    Waiting, AwaitingSnapshot, Paused, Loading, CatchingUp, Publishing, Streaming, Validating,
    Retrying, ReinitializationRequired
}

public enum PipelineAction { Pause, Resume, Initialize, Validate }

public sealed record TableProgress(
    string Name, long? Copied = null, int? Pending = null, string? MinimumLsn = null,
    string? LastAppliedLsn = null, TableValidation? Validation = null);

// Heartbeats come from the worker itself. A healthy idle poll need not move
// an LSN, and the scheduler publishing this view must never advance a pulse.
public sealed record WorkerPulse(DateTime HeartbeatUtc, DateTime? ProgressUtc = null,
    DateTime? WaitingUntilUtc = null, DateTime? PendingSinceUtc = null)
{
    public TimeSpan HeartbeatAge(DateTime nowUtc) => Age(nowUtc, WaitingUntilUtc ?? HeartbeatUtc);

    public TimeSpan? StalledFor(DateTime nowUtc) => PendingSinceUtc is { } start
        ? Age(nowUtc, ProgressUtc is { } progress && progress > start ? progress : start)
        : null;

    private static TimeSpan Age(DateTime now, DateTime since) => now > since ? now - since : TimeSpan.Zero;

    internal static WorkerPulse Beat(WorkerPulse? last, DateTime now, TimeSpan? wait = null) =>
        new(now, last?.ProgressUtc, now + wait, last?.PendingSinceUtc);

    internal static WorkerPulse Observe(WorkerPulse? last, DateTime now, bool advanced, bool behind) =>
        new(now, advanced ? now : last?.ProgressUtc, null, behind ? last?.PendingSinceUtc ?? now : null);
}

public sealed record PipelineView(
    PipelinePhase Phase, string? Detail, string? Checkpoint = null, string? CaptureHead = null,
    TimeSpan? CaptureLag = null, TimeSpan? ApplyLag = null, bool Paused = false,
    DateTime? AppliedAt = null, DateTime? ValidatedAt = null, string? Error = null, string? FailedLsn = null,
    string? ActionError = null, PipelineAction? PendingAction = null, TableProgress[]? Tables = null,
    string? DistributedThrough = null, long? Backlog = null, string? CaptureError = null, DateTime? CapturedAt = null,
    string? CaptureOwner = null, string? ApplyOwner = null, long? BacklogBytes = null,
    TimeSpan? RetentionMargin = null, TimeSpan? DistributionLag = null, long? CapacityBytes = null)
{
    public ReconciliationStatus? Reconciliation { get; init; }
    public CdcHealth? Cdc { get; init; }
    public CapacityForecast? Forecast { get; init; }
    [System.Text.Json.Serialization.JsonIgnore]
    public string[]? Warnings { get; init; }
    public WorkerPulse? Reader { get; init; }
    public WorkerPulse? Apply { get; init; }
    public int ReaderRetries { get; init; }
    public int ApplyRetries { get; init; }
    public bool ReaderDistributorOffline { get; init; }
    public bool ApplyDistributorOffline { get; init; }
    public bool CaptureIntegrityFailure { get; init; }
    public bool ApplyIntegrityFailure { get; init; }
    internal bool TargetUnavailable { get; init; }
    public DateTime? BacklogSinceUtc { get; init; }
    // Capture head age grows on idle sources. Only add measured CDC latency.
    public TimeSpan? EndToEndLag => ApplyLag + (DistributionLag ?? TimeSpan.Zero)
        + (Cdc?.CaptureLatency ?? TimeSpan.Zero);

    public bool CapacityWarning => Forecast is { Blocked: true } or { RetentionRisk: true }
        || CapacityBytes is > 0 && BacklogBytes >= CapacityBytes * 0.8;
    public bool RetentionWarning => RetentionMargin is { TotalMinutes: < 30 } &&
        (DistributionLag ?? ApplyLag) is { TotalMinutes: >= 1 };
    public bool HasAlert => CaptureError is not null || Error is not null
        || (Warnings is null ? CapacityWarning || RetentionWarning ||
            (Phase == PipelinePhase.Streaming && !Paused && ApplyLag is { TotalSeconds: >= 60 }) : Warnings.Length > 0)
        || Phase is PipelinePhase.Retrying or PipelinePhase.ReinitializationRequired or PipelinePhase.Waiting
        || Tables?.Any(t => t.Validation is { Matches: false }) == true;
    public bool IsBusy => PendingAction is not null || Phase is PipelinePhase.Loading or PipelinePhase.CatchingUp
        or PipelinePhase.Publishing or PipelinePhase.Validating;
}

internal sealed class PipelineRun(PipelineDefinition definition, TimeProvider? clock = null)
{
    private readonly object gate = new();
    private readonly Channel<PipelineAction> actions = Channel.CreateBounded<PipelineAction>(1);
    private PipelineView view = new(PipelinePhase.Waiting, null,
        Tables: definition.Tables.Select(table => new TableProgress(table.TargetName)).ToArray());
    // Both positions are observed under gate. The target consumes the distributor
    // checkpoint, or the SQL Server capture head in direct mode.
    private Position? available;
    private Position? lastCheckpoint;
    private DateTime UtcNow => (clock ?? TimeProvider.System).GetUtcNow().UtcDateTime;

    public PipelineView View => Volatile.Read(ref view);
    public bool HasPending => actions.Reader.TryPeek(out _);
    public ChannelReader<PipelineAction> Actions => actions.Reader;

    public StreamBudget Budget { get; } = new();
    public CapacityTracker Capacity { get; } = new(clock ?? TimeProvider.System);
    public void SetForecast(CapacityForecast forecast) => Update(current => current with { Forecast = forecast });

    public void BeatReader(TimeSpan? wait = null) => Update(current => current with
    {
        Reader = WorkerPulse.Beat(current.Reader, UtcNow, wait)
    });

    public void BeatApply(TimeSpan? wait = null) => Update(current => current with
    {
        Apply = WorkerPulse.Beat(current.Apply, UtcNow, wait)
    });

    public void ReaderWaiting(bool blocked) => Update(current => current with
    {
        Reader = WorkerPulse.Observe(current.Reader, UtcNow, advanced: false, behind: blocked),
        ReaderDistributorOffline = false,
        CaptureError = blocked ? current.CaptureError : null,
        CaptureIntegrityFailure = blocked && current.CaptureIntegrityFailure,
        ReaderRetries = blocked ? current.ReaderRetries : 0
    });

    private PipelineView ObserveApply(PipelineView current, Position? checkpoint)
    {
        var now = UtcNow;
        var streaming = current.Phase == PipelinePhase.Streaming;
        var advanced = lastCheckpoint is not null && checkpoint?.Lsn > lastCheckpoint.Lsn;
        lastCheckpoint = checkpoint;
        return current with
        {
            ApplyLag = Lag(available?.SourceTime, checkpoint?.SourceTime),
            Apply = WorkerPulse.Observe(current.Apply, now, advanced, streaming && available?.Lsn > checkpoint?.Lsn),
            // Only a fresh queue read can confirm that the backlog drained.
            // Reaching the previous window's high watermark is not sufficient.
            BacklogSinceUtc = streaming && current.Backlog > 0 ? current.BacklogSinceUtc ?? now : null
        };
    }

    public bool Queue(PipelineAction action)
    {
        lock (gate)
        {
            if (view.IsBusy || !Enum.IsDefined(action) || !actions.Writer.TryWrite(action))
            {
                return false;
            }

            view = view with { PendingAction = action, ActionError = null };
            return true;
        }
    }

    // Only the apply worker calls BeginAction, SetState and CompleteAction.
    // A failed connection attempt must not reuse the last poll's paused flag.
    private PipelineState? observedState;

    public PipelineAction? BeginAction()
    {
        lock (gate)
        {
            observedState = null;
            if (actions.Reader.TryRead(out var queued)) return queued;
            if (view.PendingAction is not (PipelineAction.Pause or PipelineAction.Resume)) return null;
            view = view with { ActionError = null };
            return view.PendingAction;
        }
    }

    public void CompleteAction() => Update(current =>
    {
        if (current.PendingAction is PipelineAction.Pause or PipelineAction.Resume)
        {
            var pause = current.PendingAction == PipelineAction.Pause;
            var rejected = !pause && observedState?.ReinitializeReason is not null;
            if (!rejected && observedState?.Paused != pause)
            {
                // Keep the request pending across backoff and retry before processing
                // more data. Takeover also retries these two idempotent actions.
                return current;
            }
        }
        return current with { PendingAction = null };
    });

    public void SetActionError(string error) => Update(current => current with { ActionError = error });
    public void SetPhase(PipelinePhase phase, string? detail) => Update(current =>
        ObserveApply(current with { Phase = phase, Detail = detail }, lastCheckpoint));

    public void SetState(PipelineState state)
    {
        observedState = state;
        var phase = state.ReinitializeReason is not null ? PipelinePhase.ReinitializationRequired
            : state.Paused ? PipelinePhase.Paused
            : state.Checkpoint is null ? PipelinePhase.AwaitingSnapshot
            : PipelinePhase.Streaming;
        var detail = phase switch
        {
            PipelinePhase.ReinitializationRequired => state.ReinitializeReason,
            PipelinePhase.AwaitingSnapshot => "Initialize from a consistent SQL Server snapshot.",
            _ => null
        };
        Update(current => ObserveApply(current with
        {
            Phase = phase,
            TargetUnavailable = false,
            Detail = detail,
            Checkpoint = state.Checkpoint?.Lsn.ToString(),
            Paused = state.Paused,
            AppliedAt = state.AppliedAt,
            ValidatedAt = state.ValidatedAt,
            Error = state.LastError,
            FailedLsn = state.FailedLsn?.ToString(),
            Tables = current.Tables!.Select((table, index) => table with
            {
                Validation = state.Validation.ElementAtOrDefault(index) is { } result && result.Table == table.Name
                    ? result : null
            }).ToArray()
        }, state.Checkpoint));
    }

    public void SetReconciliation(ReconciliationStatus status) =>
        Update(current => current with { Reconciliation = status });

    public void SetApplyOwner(string owner) => Update(current => current with { ApplyOwner = owner });
    public void SetCaptureFailure(Exception error) => Update(current => current with
    {
        ReaderDistributorOffline = error is DistributorUnavailableException,
        CaptureError = ReplicationErrors.Describe(error),
        CaptureIntegrityFailure = current.CaptureIntegrityFailure || error is ReinitializationRequiredException
            || IsIntegrityError(error),
        ReaderRetries = Math.Min(1000, current.ReaderRetries + 1)
    });

    public void SetStream(StreamState state, bool fromReader = false) => Update(current =>
    {
        // A subscriber read can finish after a newer publisher commit.
        if (state.Captured.Lsn < available?.Lsn) return current;
        available = state.Captured;
        var next = current with
        {
            DistributedThrough = state.Captured.Lsn.ToString(), Backlog = state.Backlog, CapturedAt = state.CapturedAt,
            CaptureOwner = state.Owner, BacklogBytes = state.Bytes,
            ApplyLag = Lag(available.SourceTime, lastCheckpoint?.SourceTime)
        };
        // A responsive publisher must not keep an unresponsive subscriber green.
        return fromReader ? next : ObserveApply(next, lastCheckpoint);
    });

    public void SetCaptured(CapturePlan plan, CdcWindow window, Position previous, bool fromReader = true) => Update(current =>
    {
        if (window.Through.Lsn < available?.Lsn) return current;
        available = window.Through;
        return current with
        {
            Reader = fromReader ? WorkerPulse.Observe(current.Reader, UtcNow,
                window.Through.Lsn > previous.Lsn, window.Through.Lsn < window.Head.Lsn) : current.Reader,
            ReaderRetries = 0, CaptureIntegrityFailure = false, ReaderDistributorOffline = false,
            CaptureHead = window.Head.Lsn.ToString(), CaptureLag = Lag(window.SourceNow, window.Head.SourceTime),
            CaptureError = null, CaptureOwner = Environment.MachineName, DistributedThrough = window.Through.Lsn.ToString(),
            RetentionMargin = Lag(window.Through.SourceTime, window.RetentionStart),
            DistributionLag = Lag(window.Head.SourceTime, window.Through.SourceTime),
            ApplyLag = Lag(available.SourceTime, lastCheckpoint?.SourceTime),
            Tables = current.Tables!.Select((table, index) => table with
            {
                MinimumLsn = window.Min[plan.Tables[index].Source.CaptureInstance].ToString()
            }).ToArray()
        };
    });

    public void StartLoad() => Update(current => current with
    {
        Apply = WorkerPulse.Observe(current.Apply, UtcNow, advanced: false, behind: false),
        BacklogSinceUtc = null,
        Phase = PipelinePhase.Loading,
        Detail = "Copying a transactionally consistent SQL Server snapshot into PostgreSQL staging.",
        Tables = current.Tables!.Select(table => table with { Copied = null, Pending = null }).ToArray()
    });

    public void SetWindow(BoundPipeline bound, CdcWindow window, bool showPending = true)
    {
        // A private staging window must not replace the live publisher's metrics.
        if (definition.Distributor is not null)
        {
            BeatApply();
            return;
        }
        Update(current =>
        {
            available = window.Head;
            return ObserveApply(current with
            {
                RetentionMargin = Lag(lastCheckpoint?.SourceTime, window.RetentionStart),
                CaptureHead = window.Head.Lsn.IsZero ? null : window.Head.Lsn.ToString(),
                CaptureLag = Lag(window.SourceNow, window.Head.SourceTime),
                Tables = current.Tables!.Select((table, index) => table with
                {
                    MinimumLsn = window.Min[bound.Tables[index].Source.CaptureInstance].ToString(),
                    Pending = showPending ? window.ChangeCounts[index] : null
                }).ToArray()
            }, lastCheckpoint);
        });
    }

    public void SetCopied(BoundTable table, long count) => Update(current => current with
    {
        Apply = WorkerPulse.Beat(current.Apply, UtcNow),
        Tables = current.Tables!.Select((progress, index) =>
            index == table.Index ? progress with { Copied = count } : progress).ToArray()
    });

    public void SetApplied(Position position, IReadOnlyList<Change> changes)
    {
        var applied = new Dictionary<int, int>();
        if (changes is StagedChanges staged)
        {
            for (var i = 0; i < staged.TableCounts.Length; i++)
                if (staged.TableCounts[i] > 0) applied[i] = staged.TableCounts[i];
        }
        else
        {
            foreach (var change in changes)
                applied[change.TableIndex] = applied.GetValueOrDefault(change.TableIndex) + 1;
        }
        Update(current => ObserveApply(current with
        {
            Checkpoint = position.Lsn.ToString(),
            AppliedAt = UtcNow,
            Error = null, ApplyRetries = 0, ApplyIntegrityFailure = false, ApplyDistributorOffline = false,
            FailedLsn = null,
            Tables = current.Tables!.Select((table, index) => applied.TryGetValue(index, out var count)
                ? table with { LastAppliedLsn = position.Lsn.ToString(), Pending = Math.Max(0, (table.Pending ?? 0) - count) }
                : table).ToArray()
        }, position));
    }

    public void ClearFailure() => Update(current => current with
    {
        Error = null, FailedLsn = null, ApplyRetries = 0, ApplyIntegrityFailure = false, ApplyDistributorOffline = false
    });

    public void ClearRetries() => Update(current => current with { ApplyRetries = 0, ApplyDistributorOffline = false });

    private static bool IsIntegrityError(Exception error) =>
        error is DataIntegrityException or TransactionApplyException { InnerException: DataIntegrityException };

    public void SetFailure(Exception exception, bool reinitialize, bool fromAction, bool targetUnavailable = false)
    {
        var error = ReplicationErrors.Describe(exception);
        Update(current => current with
        {
            Phase = reinitialize ? PipelinePhase.ReinitializationRequired : PipelinePhase.Retrying,
            TargetUnavailable = targetUnavailable,
            ApplyDistributorOffline = exception is DistributorUnavailableException,
            ApplyRetries = reinitialize ? 0 : Math.Min(1000, current.ApplyRetries + 1),
            ApplyIntegrityFailure = current.ApplyIntegrityFailure || IsIntegrityError(exception),
            Detail = reinitialize ? error : null,
            Error = error,
            FailedLsn = exception is TransactionApplyException failure ? failure.Lsn.ToString() : null,
            ActionError = fromAction ? error : current.ActionError
        });
    }

    private void Update(Func<PipelineView, PipelineView> update)
    {
        lock (gate)
        {
            Volatile.Write(ref view, update(view));
        }
    }

    private static TimeSpan? Lag(DateTime? later, DateTime? earlier) =>
        later is { } end && earlier is { } start ? TimeSpan.FromSeconds(Math.Max(0, (end - start).TotalSeconds)) : null;
}

public sealed partial class PipelineWorker(
    PipelineCatalog catalog, ReplicationEngine engine, IOptions<ReplicationOptions> options, ILogger<PipelineWorker> logger,
    ControlPlane? control = null, CdcHealthMonitor? cdc = null)
    : BackgroundService
{
    private readonly ConcurrentDictionary<Guid, PipelineRun> runs = new();

    private readonly ConcurrentDictionary<Guid, PipelineView> remote = new();
    private readonly HashSet<Guid> dispatched = [];
    private long refreshed;
    private volatile bool leader;
    public bool IsLeader => leader;
    public bool IsHealthy => Interlocked.Read(ref refreshed) is var stamp && stamp != 0
        && Environment.TickCount64 - stamp < 15000;
    private long lastEvaluation;
    private volatile bool incidentsOpen;
    internal void RecordEvaluation(bool recent, bool open)
    {
        incidentsOpen = open;
        Interlocked.Exchange(ref lastEvaluation, recent ? Environment.TickCount64 : 0);
    }

    public bool MonitoringHealthy => IsHealthy && (control?.IsManaged != true ||
        (Interlocked.Read(ref lastEvaluation) is var checkedAt && checkedAt != 0 &&
            Environment.TickCount64 - checkedAt < 20000));
    public bool ReplicationHealthy => IsHealthy && !incidentsOpen &&
        (catalog.All.Count == 0 || MonitoringHealthy && catalog.All.All(p => !View(p).HasAlert));

    public PipelineView View(PipelineDefinition definition)
    {
        var view = Snapshot(definition);
        var alerts = AlertRules.Evaluate(definition, view, options.Value.Alerts, DateTime.UtcNow);
        return view with
        {
            Warnings = alerts.Where(a => a.Severity is not null && a.Duration is null)
                .Select(a => a.Rule).ToArray()
        };
    }

    internal PipelineView Snapshot(PipelineDefinition definition)
    {
        if (!leader && control?.IsManaged == true && remote.TryGetValue(definition.Id, out var status)) return status;
        var first = definition.Distributor is null ? null : catalog.All.FirstOrDefault(p =>
            p.Distributor is not null && p.EffectiveStreamId == definition.EffectiveStreamId);
        return LocalView(definition, first);
    }

    internal PipelineView LocalView(PipelineDefinition definition, PipelineDefinition? first)
    {
        var local = RunFor(definition).View with { Cdc = cdc?.Get(definition.Source) };
        if (definition.Distributor is null) return local;
        local = local with { CapacityBytes = options.Value.DistributorLimitMiB * 1024L * 1024 };
        if (first is null || first.Id == definition.Id) return local;
        var capture = RunFor(first).View;
        return local with
        {
            ReaderDistributorOffline = capture.ReaderDistributorOffline,
            Reader = capture.Reader, ReaderRetries = capture.ReaderRetries, CaptureIntegrityFailure = capture.CaptureIntegrityFailure,
            CaptureError = capture.CaptureError, CaptureLag = capture.CaptureLag, CaptureHead = capture.CaptureHead,
            CaptureOwner = capture.CaptureOwner, DistributedThrough = capture.DistributedThrough,
            RetentionMargin = capture.RetentionMargin, DistributionLag = capture.DistributionLag,
            BacklogBytes = capture.BacklogBytes ?? local.BacklogBytes, Forecast = capture.Forecast,
            Tables = local.Tables!.Select((table,index) => table with
            {
                MinimumLsn = capture.Tables![index].MinimumLsn ?? table.MinimumLsn
            }).ToArray()
        };
    }

    public async Task<bool> QueueAsync(PipelineDefinition definition, PipelineAction action, CancellationToken token)
    {
        if (!Enum.IsDefined(action) || View(definition).IsBusy) return false;
        if (control?.IsManaged != true) return RunFor(definition).Queue(action);
        if (!IsHealthy) return false;
        await using var db = await control.OpenControlConnectionAsync(token);
        return await ClusterRuntime.QueueAsync(db, definition.Id, action, catalog.NodeId, token);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var workers = new Dictionary<(Guid Id, bool Capture), Task>();
        CancellationTokenSource? active = null;
        NpgsqlConnection? session = null;
        long connectionVersion = 0;
        async Task RelinquishAsync()
        {
            leader = false;
            if (active is not null)
            {
                await active.CancelAsync();
                try { await Task.WhenAll(workers.Values); }
                catch (Exception e) { logger.LogInformation("Worker stopped ({Type}).", e.GetType().Name); }
                active.Dispose();
                active = null;
                workers.Clear();
                dispatched.Clear();
                runs.Clear();
            }
            if (session is not null)
            {
                await session.DisposeAsync();
                session = null;
            }
        }

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    using var poll = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                    poll.CancelAfter(TimeSpan.FromSeconds(10));
                    await catalog.RefreshAsync(poll.Token);
                    if (control?.IsManaged == true)
                    {
                        if (connectionVersion != control.ConnectionVersion)
                        {
                            await RelinquishAsync();
                            connectionVersion = control.ConnectionVersion;
                        }
                        if (session is null)
                        {
                            session = await control.OpenControlConnectionAsync(poll.Token, dedicated: true);
                            await ClusterRuntime.EnsureAsync(session, poll.Token);
                        }
                        if (leader && !control.AllowWork)
                        {
                            await RelinquishAsync();
                            continue;
                        }
                        if (!leader && control.AllowWork && await ClusterRuntime.TryLeadAsync(session, poll.Token))
                        {
                            await ClusterRuntime.RecoverAsync(session, poll.Token);
                            foreach (var id in await ClusterRuntime.InterruptedAsync(session, poll.Token))
                            {
                                if (catalog.Find(id) is { } interrupted)
                                    RunFor(interrupted).SetActionError(ClusterRuntime.Interruption);
                            }
                            leader = true;
                        }
                        if (leader)
                        {
                            await ClusterRuntime.HeartbeatAsync(session, poll.Token);
                            var definitions = catalog.All;
                            var publishers = definitions.Where(p => p.Distributor is not null)
                                .DistinctBy(p => p.EffectiveStreamId).ToDictionary(p => p.EffectiveStreamId);
                            var updates = definitions.Select(p =>
                            {
                                // Completion and dispatch eligibility must be decided from the same view.
                                var view = LocalView(p, publishers.GetValueOrDefault(p.EffectiveStreamId));
                                return new ClusterRuntime.Update(p.Id, view, dispatched.Contains(p.Id) && !view.IsBusy);
                            }).ToArray();
                            var claims = await ClusterRuntime.PublishBatchAsync(session, catalog.NodeId, updates, poll.Token);
                            foreach (var update in updates)
                            {
                                if (update.Completed) dispatched.Remove(update.Pipeline);
                                if (claims.TryGetValue(update.Pipeline, out var action))
                                {
                                    if (!dispatched.Add(update.Pipeline) || !runs[update.Pipeline].Queue(action))
                                        throw new ReplicationException("Unable to dispatch a claimed action. Recovering scheduler ownership.");
                                }
                            }
                        }
                        else
                        {
                            foreach (var (id, view) in await ClusterRuntime.ReadAsync(session, poll.Token))
                                remote[id] = view;
                        }
                    }
                    else leader = control?.NeedsSetup != true;

                    if (leader)
                    {
                        active ??= CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                        // Guid.Empty is reserved and cannot be a pipeline or stream ID.
                        if (!workers.TryGetValue((Guid.Empty, false), out var checks) || checks.IsCompleted)
                        {
                            if (checks?.Exception is { } failure)
                                logger.LogWarning("Restarting reconciliation scheduler ({Type}).", failure.GetBaseException().GetType().Name);
                            workers[(Guid.Empty, false)] = ReconciliationLoopAsync(active.Token);
                        }
                        if (cdc is not null && (!workers.TryGetValue((Guid.Empty, true), out var probes) || probes.IsCompleted))
                        {
                            if (probes?.Exception is { } failure)
                                logger.LogWarning("Restarting CDC monitor ({Type}).", failure.GetBaseException().GetType().Name);
                            workers[(Guid.Empty, true)] = cdc.RunAsync(catalog, active.Token);
                        }
                        foreach (var pipeline in catalog.All)
                            Supervise((pipeline.Id, false), pipeline, workers, active.Token);
                        foreach (var pipeline in catalog.All.Where(p => p.Distributor is not null).DistinctBy(p => p.EffectiveStreamId))
                            Supervise((pipeline.EffectiveStreamId, true), pipeline, workers, active.Token);
                    }
                    Interlocked.Exchange(ref refreshed, Environment.TickCount64);
                }
                catch (Exception error) when (!stoppingToken.IsCancellationRequested)
                {
                    Interlocked.Exchange(ref refreshed, 0);
                    logger.LogWarning("Control database unavailable. Stopping workers ({Type}).", error.GetType().Name);
                    await RelinquishAsync();
                    await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken);
                }
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        finally { await RelinquishAsync(); }
    }

    private void Supervise((Guid Id, bool Capture) key, PipelineDefinition pipeline,
        Dictionary<(Guid, bool), Task> workers, CancellationToken token)
    {
        if (workers.TryGetValue(key, out var old))
        {
            if (!old.IsCompleted) return;
            logger.LogWarning("Restarting exited worker {Id} (capture={Capture}, failure={Type}).",
                key.Id, key.Capture, old.Exception?.GetBaseException().GetType().Name ?? "none");
        }
        workers[key] = key.Capture ? CaptureLoopAsync(pipeline, token) : WorkAsync(pipeline, token);
    }

    private async Task CaptureLoopAsync(PipelineDefinition pipeline, CancellationToken token)
    {
        var run = RunFor(pipeline);
        while (!token.IsCancellationRequested)
        {
            run.BeatReader();
            try
            {
                var prior = run.View.DistributedThrough;
                var backlog = await engine.CaptureAsync(pipeline, run, token);
                if (backlog)
                {
                    // Give delivery more time near the cap, outside all DB locks.
                    // Never slow cleanup passes or a retry of a smaller prefix.
                    if (run.View.Forecast?.Throttled == true && prior != run.View.DistributedThrough)
                        await Task.Delay(100, token);
                    continue;
                }
            }
            catch (Exception error) when (!token.IsCancellationRequested)
            {
                run.SetCaptureFailure(error);
                logger.LogWarning("Capture {Id} failed ({Type}). {Error}", pipeline.EffectiveStreamId, error.GetType().Name, run.View.CaptureError);
            }
            var wait = PollDelay(run.View.ReaderRetries);
            if (run.View.Forecast?.Blocked == true && wait.TotalSeconds < 5)
                wait = TimeSpan.FromSeconds(5);
            run.BeatReader(wait);
            await Task.Delay(wait, token);
        }
    }

    private TimeSpan PollDelay(int failures) => RetryDelay(options.Value.PollSeconds, failures);

    // Allow two ordinary polls for a brief failover. Back off sustained
    // failures, keeping the operator's poll interval as the minimum.
    internal static TimeSpan RetryDelay(int pollSeconds, int failures) =>
        TimeSpan.FromSeconds(Math.Min(Math.Max(30, pollSeconds),
            pollSeconds * (1 << Math.Clamp(failures - 2, 0, 5))));

    internal static TimeSpan ApplyDelay(int pollSeconds, PipelineView view)
    {
        var retries = view.ApplyRetries;
        // Probe for a recovering target when there is a known backlog. A
        // prolonged failure returns to the normal sustained-outage ceiling.
        if (view.Backlog > 0 && !view.ApplyIntegrityFailure && !view.ApplyDistributorOffline)
        {
            if (retries is >= 3 and <= 8) retries = 3;
            else if (view.TargetUnavailable && retries is >= 9 and <= 24)
                return TimeSpan.FromSeconds(Math.Max(pollSeconds, 5));
        }
        return RetryDelay(pollSeconds, retries);
    }

    private async Task WorkAsync(PipelineDefinition pipeline, CancellationToken token)
    {
        var run = RunFor(pipeline);
        try
        {
            while (!token.IsCancellationRequested)
            {
                run.BeatApply();
                var action = run.BeginAction();
                bool backlog;
                try
                {
                    backlog = await engine.RunAsync(pipeline, run, action, token);
                }
                catch (Exception exception) when (!token.IsCancellationRequested)
                {
                    run.SetFailure(exception, reinitialize: false, fromAction: action is not null);
                    logger.LogWarning("Pipeline {PipelineId} could not run ({ErrorType}). {Description}",
                        pipeline.Id, exception.GetType().Name, ReplicationErrors.Describe(exception));
                    backlog = false;
                }
                finally
                {
                    if (action is not null)
                    {
                        run.CompleteAction();
                    }
                }

                if (run.View.Phase != PipelinePhase.Retrying && run.View.ApplyRetries > 0) run.ClearRetries();
                if (!backlog)
                {
                    using var delay = CancellationTokenSource.CreateLinkedTokenSource(token);
                    var wait = ApplyDelay(options.Value.PollSeconds, run.View);
                    run.BeatApply(wait);
                    delay.CancelAfter(wait);
                    try
                    {
                        await run.Actions.WaitToReadAsync(delay.Token);
                    }
                    catch (OperationCanceledException) when (!token.IsCancellationRequested)
                    {
                        // The next periodic poll is due.
                    }
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
    }

    private PipelineRun RunFor(PipelineDefinition pipeline) => runs.GetOrAdd(pipeline.Id, _ => new PipelineRun(pipeline));
}
