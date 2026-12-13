using System.Text.Json;
using DataReplicator.Replication;

namespace DataReplicator.Tests;

public sealed class WorkerTelemetryTests
{
    private sealed class Clock : TimeProvider
    {
        public DateTime Now { get; private set; } = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        public override DateTimeOffset GetUtcNow() => new(Now);
        public void Advance(int seconds) => Now = Now.AddSeconds(seconds);
    }

    private static readonly PipelineDefinition Pipeline = new(Guid.NewGuid(), "orders", "sql", "pg", [], "queue");
    private static Position At(int seconds) => new(new Lsn(Convert.FromHexString(seconds.ToString("X20"))),
        new DateTime(2026, 12, 1).AddSeconds(seconds));
    private static PipelineState State(int seconds) => new(At(seconds), "sig", false, null, null, null, null, null, []);
    private static StreamState Stream(int seconds, long pending) => new(new SourceSchema(Guid.NewGuid(), Guid.NewGuid(),
        true, []), At(seconds), default, 0, DateTime.UnixEpoch, null, null, null, pending);
    private static CdcWindow Window(int head, int through) => new(At(head), At(head).SourceTime!.Value.AddDays(1),
        At(through), [], new Dictionary<string, Lsn>(), []);

    [Fact]
    public void WorkerDelaysAndQuietSourcesDoNotReportStalls()
    {
        var clock = new Clock();
        var direct = Pipeline with { Distributor = null };
        var run = new PipelineRun(direct, clock);
        run.SetState(State(10));
        run.SetWindow(new BoundPipeline(direct, [], [], "", ""), Window(10, 10));
        run.BeatApply(TimeSpan.FromMinutes(5));
        clock.Advance(290);
        Assert.Equal(TimeSpan.Zero, run.View.Apply!.HeartbeatAge(clock.Now));
        Assert.Null(run.View.Apply.StalledFor(clock.Now));
        Assert.Null(run.View.Reader);
        Assert.Equal(TimeSpan.FromDays(1), run.View.CaptureLag);
        Assert.Equal(TimeSpan.Zero, run.View.EndToEndLag);
        clock.Advance(100);
        Assert.Equal(TimeSpan.FromSeconds(90), run.View.Apply.HeartbeatAge(clock.Now));
        run.BeatApply();
        Assert.Null(run.View.Apply.WaitingUntilUtc);
        Assert.Equal(TimeSpan.Zero, run.View.Apply.HeartbeatAge(clock.Now));
        Assert.Null(run.View.Apply.ProgressUtc);
    }

    [Fact]
    public void HealthyPublisherCannotMaskHungSubscriberAndLagStagesDoNotOverlap()
    {
        var clock = new Clock();
        var run = new PipelineRun(Pipeline, clock);
        run.SetState(State(10));
        run.SetStream(Stream(30, 1));
        clock.Advance(80);
        run.SetStream(Stream(40, 2), fromReader: true);
        run.SetCaptured(new CapturePlan(Pipeline, "", []), Window(100, 60), At(40));
        var view = run.View with { Cdc = new CdcHealth(clock.Now, true, null, TimeSpan.FromSeconds(3), false, null, false) };
        Assert.Equal(TimeSpan.Zero, view.Reader!.HeartbeatAge(clock.Now));
        Assert.Equal(clock.Now, view.Reader.ProgressUtc);
        Assert.Equal(TimeSpan.FromSeconds(80), view.Apply!.HeartbeatAge(clock.Now));
        Assert.Equal(TimeSpan.FromSeconds(50), view.ApplyLag);
        Assert.Equal(TimeSpan.FromSeconds(40), view.DistributionLag);
        Assert.Equal(TimeSpan.FromSeconds(93), view.EndToEndLag);
        var remote = JsonSerializer.Deserialize<PipelineView>(JsonSerializer.Serialize(view))!;
        Assert.Equal(view.Apply, remote.Apply);
        Assert.Equal(view.Reader, remote.Reader);
        Assert.Equal(view.EndToEndLag, remote.EndToEndLag);
        clock.Advance(50);
        run.SetStream(Stream(30, 1)); // Older in-flight read cannot roll back the publisher position.
        Assert.Equal(At(60).Lsn.ToString(), run.View.DistributedThrough);
        run.BeatApply();
        Assert.Equal(TimeSpan.FromSeconds(50), run.View.Reader!.HeartbeatAge(clock.Now));
        Assert.Equal(TimeSpan.FromSeconds(130), run.View.Apply!.StalledFor(clock.Now));
    }

    [Fact]
    public void BacklogDurationAndStalledTimeTrackDifferentEvents()
    {
        var clock = new Clock();
        var run = new PipelineRun(Pipeline, clock);
        var start = clock.Now;
        run.SetState(State(10));
        run.SetStream(Stream(30, 2));
        clock.Advance(120);
        run.SetState(State(10));
        run.SetStream(Stream(30, 2));
        Assert.Equal(TimeSpan.FromMinutes(2), run.View.Apply!.StalledFor(clock.Now));
        run.SetApplied(At(20), []);
        Assert.Equal(TimeSpan.Zero, run.View.Apply.StalledFor(clock.Now));
        Assert.Equal(start, run.View.BacklogSinceUtc);
        clock.Advance(30);
        run.SetState(State(20) with { Paused = true });
        Assert.Null(run.View.Apply.StalledFor(clock.Now));
        Assert.Null(run.View.BacklogSinceUtc);
        clock.Advance(400);
        run.SetState(State(20));
        Assert.Equal(clock.Now, run.View.BacklogSinceUtc);
        Assert.Equal(TimeSpan.Zero, run.View.Apply.StalledFor(clock.Now));
        var resumed = clock.Now;
        clock.Advance(20);
        run.SetApplied(At(30), []);
        run.SetStream(Stream(40, 1));
        Assert.Equal(resumed, run.View.BacklogSinceUtc);
        run.SetApplied(At(40), []);
        run.SetStream(Stream(40, 0));
        Assert.Null(run.View.BacklogSinceUtc);
        Assert.Null(run.View.Apply.StalledFor(clock.Now));
        Assert.Equal(TimeSpan.Zero, run.View.ApplyLag);
    }

    [Fact]
    public void BlockedCaptureIsDistinctFromAwaitingFirstSnapshot()
    {
        var clock = new Clock();
        var run = new PipelineRun(Pipeline, clock);
        run.ReaderWaiting(blocked: false);
        clock.Advance(90);
        Assert.Null(run.View.Reader!.StalledFor(clock.Now));
        run.ReaderWaiting(blocked: true);
        clock.Advance(120);
        run.ReaderWaiting(blocked: true);
        Assert.Equal(TimeSpan.FromMinutes(2), run.View.Reader.StalledFor(clock.Now));
        run.SetCaptured(new CapturePlan(Pipeline, "", []), Window(30, 30), At(10));
        Assert.Null(run.View.Reader.StalledFor(clock.Now));
        run.StartLoad();
        clock.Advance(90);
        run.SetWindow(new BoundPipeline(Pipeline, [], [], "", ""), Window(200, 100), showPending: false);
        Assert.Equal(At(30).Lsn.ToString(), run.View.CaptureHead);
        Assert.Equal(TimeSpan.Zero, run.View.Apply!.HeartbeatAge(clock.Now));
        Assert.Null(run.View.Apply.StalledFor(clock.Now));
        Assert.Equal(TimeSpan.FromSeconds(90), run.View.Reader.HeartbeatAge(clock.Now));
    }

    [Fact]
    public void ConsecutiveRetriesAreBoundedAndIntegrityFailurePersistsUntilRecovery()
    {
        var run = new PipelineRun(Pipeline);
        var order = new TransactionApplyException(At(1).Lsn, new CaptureOrderException("Order"));
        run.SetCaptureFailure(order);
        run.SetFailure(order, false, false);
        run.SetCaptureFailure(new TimeoutException());
        Assert.True(run.View.CaptureIntegrityFailure);
        Assert.Equal(2, run.View.ReaderRetries);
        var timeout = new TimeoutException();
        for (var i = 0; i < 1001; i++)
        {
            run.SetCaptureFailure(timeout);
            run.SetFailure(timeout, false, false);
        }
        Assert.Equal(1000, run.View.ReaderRetries);
        Assert.Equal(1000, run.View.ApplyRetries);
        run.SetCaptured(new CapturePlan(Pipeline, "", []), Window(10, 10), At(1));
        Assert.Equal(0, run.View.ReaderRetries);
        Assert.False(run.View.CaptureIntegrityFailure);
        Assert.Null(run.View.CaptureError);
        Assert.Equal(1000, run.View.ApplyRetries);
        Assert.True(run.View.ApplyIntegrityFailure);
        run.SetApplied(At(10), []);
        Assert.Equal(0, run.View.ApplyRetries);
        Assert.False(run.View.ApplyIntegrityFailure);
    }
}
