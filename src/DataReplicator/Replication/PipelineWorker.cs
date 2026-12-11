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

public sealed record PipelineView(
    PipelinePhase Phase, string? Detail, string? Checkpoint = null, string? CaptureHead = null,
    TimeSpan? CaptureLag = null, TimeSpan? ApplyLag = null, bool Paused = false,
    DateTime? AppliedAt = null, DateTime? ValidatedAt = null, string? Error = null, string? FailedLsn = null,
    string? ActionError = null, PipelineAction? PendingAction = null, TableProgress[]? Tables = null,
    string? DistributedThrough = null, long? Backlog = null, string? CaptureError = null, DateTime? CapturedAt = null,
    string? CaptureOwner = null, string? ApplyOwner = null, long? BacklogBytes = null,
    TimeSpan? RetentionMargin = null, TimeSpan? DistributionLag = null, long? CapacityBytes = null)
{
    public bool CapacityWarning => CapacityBytes is > 0 && BacklogBytes >= CapacityBytes * 0.8;
    public bool RetentionWarning => RetentionMargin is { TotalMinutes: < 30 } &&
        (DistributionLag ?? ApplyLag) is { TotalMinutes: >= 1 };
    public bool HasAlert => CaptureError is not null || Error is not null || CapacityWarning || RetentionWarning
        || Phase is PipelinePhase.Retrying or PipelinePhase.ReinitializationRequired or PipelinePhase.Waiting
        || Tables?.Any(t => t.Validation is { Matches: false }) == true;
    public bool IsBusy => PendingAction is not null || Phase is PipelinePhase.Loading or PipelinePhase.CatchingUp
        or PipelinePhase.Publishing or PipelinePhase.Validating;
}

internal sealed class PipelineRun(PipelineDefinition definition)
{
    private readonly object gate = new();
    private readonly Channel<PipelineAction> actions = Channel.CreateBounded<PipelineAction>(1);
    private PipelineView view = new(PipelinePhase.Waiting, null,
        Tables: definition.Tables.Select(table => new TableProgress(table.TargetName)).ToArray());
    private volatile Position? captureHead;
    private volatile Position? lastCheckpoint;

    public PipelineView View => Volatile.Read(ref view);
    public bool HasPending => actions.Reader.TryPeek(out _);
    public ChannelReader<PipelineAction> Actions => actions.Reader;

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
    public void SetPhase(PipelinePhase phase, string? detail) => Update(current => current with { Phase = phase, Detail = detail });

    public void SetState(PipelineState state)
    {
        observedState = state;
        lastCheckpoint = state.Checkpoint;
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
        Update(current => current with
        {
            Phase = phase,
            Detail = detail,
            Checkpoint = state.Checkpoint?.Lsn.ToString(),
            ApplyLag = Lag(captureHead?.SourceTime, state.Checkpoint?.SourceTime),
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
        });
    }

    public void SetApplyOwner(string owner) => Update(current => current with { ApplyOwner = owner });
    public void SetCaptureError(string? error) => Update(current => current with { CaptureError = error });

    public void SetStream(StreamState state) => Update(current => current with
    {
        DistributedThrough = state.Captured.Lsn.ToString(), Backlog = state.Backlog, CapturedAt = state.CapturedAt,
        CaptureOwner = state.Owner, BacklogBytes = state.Bytes,
        ApplyLag = Lag(captureHead?.SourceTime ?? state.Captured.SourceTime, lastCheckpoint?.SourceTime)
    });

    public void SetCaptured(CapturePlan plan, CdcWindow window)
    {
        captureHead = window.Head;
        Update(current => current with
        {
            CaptureHead = window.Head.Lsn.ToString(), CaptureLag = Lag(window.SourceNow, window.Head.SourceTime),
            CaptureError = null, CaptureOwner = Environment.MachineName, DistributedThrough = window.Through.Lsn.ToString(),
            RetentionMargin = Lag(window.Through.SourceTime, window.RetentionStart),
            DistributionLag = Lag(window.Head.SourceTime, window.Through.SourceTime),
            ApplyLag = Lag(window.Head.SourceTime, lastCheckpoint?.SourceTime),
            Tables = current.Tables!.Select((table, index) => table with
            {
                MinimumLsn = window.Min[plan.Tables[index].Source.CaptureInstance].ToString()
            }).ToArray()
        });
    }

    public void StartLoad() => Update(current => current with
    {
        Phase = PipelinePhase.Loading,
        Detail = "Copying a transactionally consistent SQL Server snapshot into PostgreSQL staging.",
        Tables = current.Tables!.Select(table => table with { Copied = null, Pending = null }).ToArray()
    });

    public void SetWindow(BoundPipeline bound, CdcWindow window, bool showPending = true)
    {
        captureHead = window.Head;
        Update(current => current with
        {
            RetentionMargin = Lag(lastCheckpoint?.SourceTime, window.RetentionStart),
            CaptureHead = window.Head.Lsn.IsZero ? null : window.Head.Lsn.ToString(),
            CaptureLag = Lag(window.SourceNow, window.Head.SourceTime),
            ApplyLag = Lag(window.Head.SourceTime, lastCheckpoint?.SourceTime),
            Tables = current.Tables!.Select((table, index) => table with
            {
                MinimumLsn = window.Min[bound.Tables[index].Source.CaptureInstance].ToString(),
                Pending = showPending ? window.ChangeCounts[index] : null
            }).ToArray()
        });
    }

    public void SetCopied(BoundTable table, long count) => Update(current => current with
    {
        Tables = current.Tables!.Select((progress, index) =>
            index == table.Index ? progress with { Copied = count } : progress).ToArray()
    });

    public void SetApplied(Position position, IReadOnlyList<Change> changes)
    {
        lastCheckpoint = position;
        var applied = changes.GroupBy(change => change.TableIndex).ToDictionary(group => group.Key, group => group.Count());
        Update(current => current with
        {
            Checkpoint = position.Lsn.ToString(),
            ApplyLag = Lag(captureHead?.SourceTime, position.SourceTime),
            AppliedAt = DateTime.UtcNow,
            Error = null,
            FailedLsn = null,
            Tables = current.Tables!.Select((table, index) => applied.TryGetValue(index, out var count)
                ? table with { LastAppliedLsn = position.Lsn.ToString(), Pending = Math.Max(0, (table.Pending ?? 0) - count) }
                : table).ToArray()
        });
    }

    public void ClearFailure() => Update(current => current with { Error = null, FailedLsn = null });

    public void SetFailure(Exception exception, bool reinitialize, bool fromAction)
    {
        var error = ReplicationErrors.Describe(exception);
        Update(current => current with
        {
            Phase = reinitialize ? PipelinePhase.ReinitializationRequired : PipelinePhase.Retrying,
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

public sealed class PipelineWorker(
    PipelineCatalog catalog, ReplicationEngine engine, IOptions<ReplicationOptions> options, ILogger<PipelineWorker> logger,
    ControlPlane? control = null)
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
    public bool ReplicationHealthy => IsHealthy && catalog.All.All(p => !View(p).HasAlert);

    public PipelineView View(PipelineDefinition definition)
    {
        if (!leader && control?.IsManaged == true && remote.TryGetValue(definition.Id, out var status)) return status;
        var first = definition.Distributor is null ? null : catalog.All.FirstOrDefault(p =>
            p.Distributor is not null && p.EffectiveStreamId == definition.EffectiveStreamId);
        return LocalView(definition, first);
    }

    private PipelineView LocalView(PipelineDefinition definition, PipelineDefinition? first)
    {
        var local = RunFor(definition).View;
        if (definition.Distributor is null) return local;
        local = local with { CapacityBytes = options.Value.DistributorLimitMiB * 1024L * 1024 };
        if (first is null || first.Id == definition.Id) return local;
        var capture = RunFor(first).View;
        return local with
        {
            CaptureError = capture.CaptureError, CaptureLag = capture.CaptureLag, CaptureHead = capture.CaptureHead,
            CaptureOwner = capture.CaptureOwner, DistributedThrough = capture.DistributedThrough,
            RetentionMargin = capture.RetentionMargin, DistributionLag = capture.DistributionLag,
            BacklogBytes = capture.BacklogBytes ?? local.BacklogBytes,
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
        var failures = 0;
        while (!token.IsCancellationRequested)
        {
            try
            {
                var backlog = await engine.CaptureAsync(pipeline, run, token);
                failures = 0;
                if (backlog) continue;
            }
            catch (Exception error) when (!token.IsCancellationRequested)
            {
                failures = Math.Min(5, failures + 1);
                var message = ReplicationErrors.Describe(error);
                run.SetCaptureError(message);
                logger.LogWarning("Capture {Id} failed ({Type}). {Error}", pipeline.EffectiveStreamId, error.GetType().Name, message);
            }
            await Task.Delay(TimeSpan.FromSeconds(Math.Min(300, options.Value.PollSeconds * (1 << failures))), token);
        }
    }

    private async Task WorkAsync(PipelineDefinition pipeline, CancellationToken token)
    {
        var run = RunFor(pipeline);
        var failures = 0;
        try
        {
            while (!token.IsCancellationRequested)
            {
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

                failures = run.View.Phase == PipelinePhase.Retrying ? Math.Min(failures + 1, 5) : 0;
                if (!backlog)
                {
                    using var delay = CancellationTokenSource.CreateLinkedTokenSource(token);
                    delay.CancelAfter(TimeSpan.FromSeconds(Math.Min(300, options.Value.PollSeconds * (1 << failures))));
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
