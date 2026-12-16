namespace DataReplicator.Replication;

public sealed partial class PipelineWorker
{
    internal static bool DueForCheck(PipelineView view, int minutes, DateTime now) =>
        minutes > 0 && view is { Phase: PipelinePhase.Streaming, Paused: false, Checkpoint: not null,
            Error: null, CaptureError: null, PendingAction: null }
        && (view.Backlog ?? 0) == 0 && view.ApplyLag is not { TotalSeconds: > 0 }
        && view.DistributionLag is not { TotalSeconds: > 0 }
        && (view.Reconciliation is null || now - view.Reconciliation.CheckedUtc >= TimeSpan.FromMinutes(minutes));

    // The scheduler's ownership token cancels every check on leadership loss.
    // These jobs never update apply/reader heartbeats or queue user actions.
    private async Task ReconciliationLoopAsync(CancellationToken token)
    {
        var active = new Dictionary<Guid, Task>();
        try
        {
            while (!token.IsCancellationRequested)
            {
                foreach (var (id, task) in active.Where(kv => kv.Value.IsCompleted).ToArray())
                {
                    active.Remove(id);
                    await task;
                }
                var minutes = options.Value.ReconciliationMinutes;
                if (minutes > 0 && active.Count < 2)
                {
                    var now = DateTime.UtcNow;
                    var due = catalog.All.Where(p => !active.ContainsKey(p.Id))
                        .Select(p => (Pipeline: p, Run: RunFor(p)))
                        .Where(pair => DueForCheck(Snapshot(pair.Pipeline), minutes, now))
                        .OrderBy(pair => pair.Run.View.Reconciliation?.CheckedUtc)
                        .Take(2 - active.Count);
                    foreach (var (pipeline, run) in due)
                        active[pipeline.Id] = CheckAsync(pipeline, run, token);
                }
                await Task.Delay(TimeSpan.FromSeconds(5), token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        finally { await Task.WhenAll(active.Values); }
    }

    private async Task CheckAsync(PipelineDefinition pipeline, PipelineRun run, CancellationToken token)
    {
        try
        {
            if (await engine.ReconcileAsync(pipeline, token) is { } status)
                run.SetReconciliation(status);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            var message = ReplicationErrors.Describe(error);
            logger.LogWarning("Incremental comparison {PipelineId} failed ({Type}). {Message}",
                pipeline.Id, error.GetType().Name, message);
            run.SetReconciliation(new(DateTime.UtcNow, run.View.Reconciliation?.OpenTables, message));
        }
    }
}
