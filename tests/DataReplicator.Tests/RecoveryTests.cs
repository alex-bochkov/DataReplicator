using DataReplicator.Replication;

namespace DataReplicator.Tests;

public sealed class RecoveryTests
{
    private static Lsn At(byte value) => new(new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, value });
    private readonly PipelineDefinition definition = new(Guid.NewGuid(), "west", "sql", "pg", [], "queue");
    private readonly PipelineState target = new(new Position(At(5), null), "bound", true, null, null, null, null, null, []);
    private readonly RecoverySource source = new(new(Guid.NewGuid(), Guid.NewGuid(), true, []),
        At(20), new Dictionary<string, Lsn> { ["dbo_a"] = At(1) }, []);

    private StreamState Stream => new(source.Schema, new Position(At(10), null), At(3), 0, DateTime.UtcNow,
        "publisher", At(2), At(5), 0, "sig");

    private RecoveryReview Check(StreamState? stream, PipelineState? state = null, bool proven = true) =>
        RecoveryReview.Assess(definition, state ?? target, stream, source, [], proven);

    [Fact]
    public void Restore_requires_identity_continuity_and_a_valid_control_position()
    {
        Assert.Equal(RecoveryStep.Blocked, Check(null).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(Stream with { Snapshot = null }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(Stream with { Floor = At(11) }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(Stream with { Captured = new(At(21), null) }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(Stream with { Captured = new(At(4), null) }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(Stream with { Acknowledged = At(12) }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(Stream, target with { Checkpoint = null }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(Stream, proven: false).Step);
        Assert.Equal(RecoveryStep.Resume, Check(Stream with { Captured = new(At(4), null), Snapshot = At(5) }).Step);
    }

    [Fact]
    public void Rewind_never_crosses_a_retention_floor_or_newer_snapshot()
    {
        var ahead = Stream with { Acknowledged = At(7) };
        Assert.Equal(RecoveryStep.Pause, Check(ahead, target with { Paused = false }).Step);
        Assert.Equal(RecoveryStep.Repair, Check(ahead).Step);
        Assert.Equal(RecoveryStep.Replace, Check(ahead with { Floor = At(6) }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(ahead with { Snapshot = At(6) }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(ahead, target with { ReinitializeReason = "Other" }).Step);
        Assert.Equal(RecoveryStep.Blocked, Check(ahead, target with { Validation = [new("a", 1, 1, 1, 1)] }).Step);
        Assert.Equal(RecoveryStep.Resume, Check(Stream with { Acknowledged = At(3) }).Step);
        Assert.Equal(RecoveryStep.Repair, Check(Stream, target with
            { ReinitializeReason = ReplicationEngine.SubscriberHistoryMismatch }).Step);
    }

    [Fact]
    public void Confirmation_binds_the_plan_and_ignores_normal_capture_progress()
    {
        var review = Check(Stream with { Acknowledged = At(8) });
        var ticket = review.Fingerprint(5);
        Assert.True(review.RequiresName);
        Assert.NotEqual(ticket, review.Fingerprint(6));
        Assert.NotEqual(ticket, (review with { Step = RecoveryStep.Resume }).Fingerprint(5));
        Assert.NotEqual(ticket, (review with { Definition = definition with { Id = Guid.NewGuid() } }).Fingerprint(5));
        Assert.NotEqual(ticket, Check(Stream with { Acknowledged = At(7) }).Fingerprint(5));
        Assert.NotEqual(ticket, Check(review.Stream, target with { Checkpoint = new(At(6), null) }).Fingerprint(5));
        Assert.Equal(ticket, Check(review.Stream! with { Captured = new(At(11), null) }).Fingerprint(5));
    }

    [Fact]
    public void Direct_delivery_uses_the_target_for_retention_checks()
    {
        RecoveryStep Direct(bool paused, RecoverySource live) => RecoveryReview.Assess(
            definition with { Distributor = null }, target with { Paused = paused }, null, live, [], true).Step;
        Assert.Equal(RecoveryStep.Resume, Direct(true, source));
        Assert.Equal(RecoveryStep.Validate, Direct(false, source));
        Assert.Equal(RecoveryStep.Blocked, Direct(true, source with { Head = At(4) }));
        Assert.Equal(RecoveryStep.Pause, Direct(false, source with { Gaps = ["gap"] }));
        Assert.Equal(RecoveryStep.Replace, Direct(true, source with { Gaps = ["gap"] }));
    }
}
