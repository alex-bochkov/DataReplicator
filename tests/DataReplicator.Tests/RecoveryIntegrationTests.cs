using DataReplicator.Replication;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Tests;

public sealed partial class ReplicationIntegrationTests
{
    private static Task SaveSubscriberBackupAsync(NpgsqlConnection target, CancellationToken token) =>
        ExecuteAsync(target, """
            BEGIN ISOLATION LEVEL REPEATABLE READ;
            CREATE TEMP TABLE backup_parent AS TABLE public.parent;
            CREATE TEMP TABLE backup_child AS TABLE public.child;
            CREATE TEMP TABLE backup_state AS TABLE data_replicator.pipeline_state;
            CREATE TEMP TABLE backup_ownership AS TABLE data_replicator.table_ownership;
            COMMIT;
            """, token);

    private static async Task VerifyRestoredSubscriberAsync(IOptions<ReplicationOptions> options,
        NpgsqlConnection target, NpgsqlConnection queue, PipelineDefinition pipeline, Lsn commit, CancellationToken token)
    {
        using var connections = new DatabaseConnections(options);
        var engine = new ReplicationEngine(connections, options, NullLogger<ReplicationEngine>.Instance);
        var run = new PipelineRun(pipeline);
        // Restore rows, ownership and checkpoint from the same consistent image. The
        // second consumer still pins this interval, but the first ACK is now ahead.
        await ExecuteAsync(target, """
            BEGIN;
            DELETE FROM public.child;
            DELETE FROM public.parent;
            DELETE FROM data_replicator.table_ownership;
            DELETE FROM data_replicator.pipeline_state;
            INSERT INTO public.parent TABLE backup_parent;
            INSERT INTO public.child TABLE backup_child;
            INSERT INTO data_replicator.pipeline_state TABLE backup_state;
            INSERT INTO data_replicator.table_ownership TABLE backup_ownership;
            COMMIT;
            """, token);
        await engine.RunAsync(pipeline, run, null, token);
        Assert.Equal(PipelinePhase.ReinitializationRequired, run.View.Phase);
        var initial = await engine.ReviewRecoveryAsync(pipeline, token);
        Assert.Equal(RecoveryStep.Pause, initial.Step);
        Assert.True(initial.Target.Checkpoint!.Lsn < commit);
        Assert.True(initial.Stream!.Acknowledged >= commit);
        Assert.Equal(2, initial.Subscribers.Count);
        await Assert.ThrowsAsync<ReplicationException>(() => engine.RepairCheckpointAsync(initial, token));
        await engine.RunAsync(pipeline, run, PipelineAction.Pause, token);
        var review = await engine.ReviewRecoveryAsync(pipeline, token);
        Assert.Equal(RecoveryStep.Repair, review.Step);
        await using (var busy = await queue.BeginTransactionAsync(token))
        {
            Assert.True(await new PostgresDistributor(queue, pipeline).LockAsync(false, token));
            await Assert.ThrowsAsync<ReplicationException>(() => engine.RepairCheckpointAsync(review, token));
            await busy.RollbackAsync(token);
        }
        await ExecuteAsync(target, "DELETE FROM data_replicator.table_ownership", token);
        await Assert.ThrowsAsync<ReplicationException>(() => engine.RepairCheckpointAsync(review, token));
        await ExecuteAsync(target, "INSERT INTO data_replicator.table_ownership TABLE backup_ownership", token);
        var stale = review with { Target = review.Target with { Signature = "changed" } };
        await Assert.ThrowsAsync<ReplicationException>(() => engine.RepairCheckpointAsync(stale, token));
        Assert.Equal(review.Stream!.Acknowledged, (await engine.ReviewRecoveryAsync(pipeline, token)).Stream!.Acknowledged);

        // Fail between commits. The retention pin survives and a fresh review
        // can complete the repair without touching the authoritative LSN.
        await ExecuteAsync(target, """
            CREATE FUNCTION interrupt_recovery() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Interrupted acknowledgement repair'; END; $$;
            CREATE TRIGGER interrupt_recovery BEFORE UPDATE ON data_replicator.pipeline_state
            FOR EACH ROW EXECUTE FUNCTION interrupt_recovery();
            """, token);
        await Assert.ThrowsAsync<PostgresException>(() => engine.RepairCheckpointAsync(review, token));
        await ExecuteAsync(target, "DROP TRIGGER interrupt_recovery ON data_replicator.pipeline_state", token);
        var interrupted = await engine.ReviewRecoveryAsync(pipeline, token);
        Assert.Equal(RecoveryStep.Repair, interrupted.Step);
        Assert.Equal(initial.Target.Checkpoint.Lsn, interrupted.Stream!.Acknowledged);
        Assert.True(interrupted.Target.Paused);
        await Assert.ThrowsAsync<ReplicationException>(() => engine.RepairCheckpointAsync(review, token));
        await engine.RepairCheckpointAsync(interrupted, token);
        var repaired = await engine.ReviewRecoveryAsync(pipeline, token);
        Assert.Equal(RecoveryStep.Resume, repaired.Step);
        Assert.Equal(initial.Target.Checkpoint, repaired.Target.Checkpoint);
        Assert.Null(repaired.Target.ReinitializeReason);
        Assert.Equal(0L, await ScalarAsync(target, "SELECT count(*) FROM public.parent WHERE id=2", token));
        await engine.RunAsync(pipeline, run, PipelineAction.Resume, token);
        var replayed = await engine.ReviewRecoveryAsync(pipeline, token);
        Assert.Equal(RecoveryStep.Validate, replayed.Step);
        Assert.True(replayed.Target.Checkpoint!.Lsn >= commit);
        Assert.Equal(replayed.Target.Checkpoint.Lsn, replayed.Stream!.Acknowledged);
        Assert.Equal(1L, await ScalarAsync(target, """
            SELECT count(*) FROM public.parent p JOIN public.child c ON p.id=c.parent_id
            WHERE p.id=2 AND p.label='committed'
            """, token));
    }

    private static async Task VerifyDamagedReplayBlockedAsync(IOptions<ReplicationOptions> options,
        PipelineDefinition pipeline, CancellationToken token)
    {
        using var connections = new DatabaseConnections(options);
        var engine = new ReplicationEngine(connections, options, NullLogger<ReplicationEngine>.Instance);
        await Assert.ThrowsAnyAsync<Exception>(() => engine.ReviewRecoveryAsync(pipeline, token));
    }
}
