using DataReplicator.Replication;

namespace DataReplicator.Tests;

public sealed class ReconciliationTests
{
    [Fact]
    public void MonitoringIsOptInAndBounded()
    {
        var defaults = new ReplicationOptions();
        Assert.True(ReplicationOptions.Valid(defaults));
        Assert.Equal(0, defaults.ReconciliationMinutes);
        Assert.False(ReplicationOptions.Valid(defaults with { ReconciliationRows = 0 }));
        Assert.False(ReplicationOptions.Valid(defaults with { ReconciliationRows = 100001 }));
        Assert.False(ReplicationOptions.Valid(defaults with { ReconciliationMinutes = -1 }));
        Assert.False(ReplicationOptions.Valid(defaults with { ReconciliationMinutes = 1441 }));
    }

    [Fact]
    public void OnlyStreamingCaughtUpPipelinesCanStartAtTheScheduledInterval()
    {
        var now = DateTime.UtcNow;
        var ready = new PipelineView(PipelinePhase.Streaming, null, Checkpoint: "0x01");
        Assert.False(PipelineWorker.DueForCheck(ready, 0, now));
        Assert.True(PipelineWorker.DueForCheck(ready, 1, now));
        foreach (var blocked in new[]
        {
            ready with { Phase = PipelinePhase.Loading }, ready with { PendingAction = PipelineAction.Pause },
            ready with { Backlog = 1 }, ready with { CaptureError = "offline" }, ready with { Error = "retrying" },
            ready with { Checkpoint = null }, ready with { Paused = true }
        })
            Assert.False(PipelineWorker.DueForCheck(blocked, 1, now));
        var recent = ready with { Reconciliation = new(now, 1, "failed") };
        Assert.False(PipelineWorker.DueForCheck(recent, 1, now.AddSeconds(59)));
        Assert.True(PipelineWorker.DueForCheck(recent, 1, now.AddMinutes(1)));
    }

    [Fact]
    public void RotationPreservesDriftUntilTheSameTableCompletesAnEntireCleanPass()
    {
        var progress = new ReconciliationProgress("sig", 0, [new(), new()]);
        progress = progress.Advance(progress.Tables[0].Advance([1], [], false));
        Assert.Equal(1, progress.Index);
        Assert.True(progress.Tables[0].Open);
        Assert.Empty(progress.Tables[0].Target!);
        progress = progress.Advance(progress.Tables[1].Advance([], [], true));
        Assert.Equal(0, progress.Index);
        Assert.False(progress.Tables[1].Open);
        var current = progress.Tables[0].Advance([], [], true);
        Assert.True(current.Open);
        Assert.Equal(2, current.Pass);
        Assert.Null(current.Source);
        current = current.Advance([], [1], true);
        Assert.True(current.Open);
        current = current.Advance([], [], true);
        Assert.False(current.Open);
    }

    [Fact]
    public void IncompletePageNeverClearsAReportedMismatchOrClaimsAFullValidation()
    {
        var definition = new PipelineDefinition(Guid.NewGuid(), "sample", "a", "b", []);
        var run = new PipelineRun(definition);
        run.SetReconciliation(new(DateTime.UtcNow, 1, "timeout"));
        var samples = AlertRules.Evaluate(definition, run.View, new(), DateTime.UtcNow);
        Assert.Contains(samples, s => s.Rule == "Reconciliation mismatch" && s.Severity == "Critical" && s.Immediate);
        Assert.Contains(samples, s => s.Rule == "Reconciliation incomplete" && s.Severity == "Warning");
        Assert.Null(run.View.ValidatedAt);
        Assert.Null(run.View.Apply);
        Assert.Null(run.View.Reader);
        run.SetReconciliation(new(DateTime.UtcNow, null, "unknown"));
        Assert.DoesNotContain(AlertRules.Evaluate(definition, run.View, new(), DateTime.UtcNow),
            s => s.Rule == "Reconciliation mismatch");
    }
}
