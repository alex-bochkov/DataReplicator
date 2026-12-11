using System.Collections.Concurrent;
using System.Threading.Channels;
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
    string? ActionError = null, PipelineAction? PendingAction = null, TableProgress[]? Tables = null)
{
    public bool IsBusy => PendingAction is not null || Phase is PipelinePhase.Loading or PipelinePhase.CatchingUp
        or PipelinePhase.Publishing or PipelinePhase.Validating;
}

internal sealed class PipelineRun(PipelineDefinition definition)
{
    private readonly object gate = new();
    private readonly Channel<PipelineAction> actions = Channel.CreateBounded<PipelineAction>(1);
    private PipelineView view = new(PipelinePhase.Waiting, null,
        Tables: definition.Tables.Select(table => new TableProgress(table.TargetName)).ToArray());
    private Position? captureHead;
    private Position? lastCheckpoint;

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

    public void CompleteAction() => Update(current => current with { PendingAction = null });
    public void SetActionError(string error) => Update(current => current with { ActionError = error });
    public void SetPhase(PipelinePhase phase, string? detail) => Update(current => current with { Phase = phase, Detail = detail });

    public void SetState(PipelineState state)
    {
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
    PipelineCatalog catalog, ReplicationEngine engine, IOptions<ReplicationOptions> options, ILogger<PipelineWorker> logger)
    : BackgroundService
{
    private readonly ConcurrentDictionary<Guid, PipelineRun> runs = new();

    public PipelineView View(PipelineDefinition definition) => RunFor(definition).View;

    public bool Queue(PipelineDefinition definition, PipelineAction action) => RunFor(definition).Queue(action);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var workers = new Dictionary<Guid, Task>();
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                foreach (var pipeline in catalog.All)
                {
                    if (!workers.ContainsKey(pipeline.Id))
                    {
                        workers.Add(pipeline.Id, WorkAsync(pipeline, stoppingToken));
                    }
                }

                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            await Task.WhenAll(workers.Values);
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
                PipelineAction? action = run.Actions.TryRead(out var queued) ? queued : null;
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
