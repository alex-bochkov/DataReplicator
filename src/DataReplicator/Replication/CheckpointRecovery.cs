using System.Data;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace DataReplicator.Replication;

internal sealed partial class SqlServerSource
{
    // The same source visibility, CDC low-watermark rules and DDL checks as capture.
    // A recovery review never creates a marker or writes to SQL Server.
    internal async Task<RecoverySource> ReviewAsync(PipelineDefinition definition, Position after, CancellationToken token)
    {
        await using var connection = await OpenAsync(token);
        await using var tx = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Snapshot, token);
        var schema = await InspectAsync(connection, tx, token);
        var (head, _) = await ReadHeadAsync(connection, tx, token);
        var gaps = new List<string>();
        if (definition.Tables.Any(mapping => !schema.Tables.Any(t => t.CaptureInstance == mapping.CaptureInstance
            && mapping.Columns.All(c => t.Columns.Any(column => column.Name == c.Source)))))
            throw new ReplicationException("A configured capture or column is missing. Review the source schema and restore lineage.");
        var plan = CapturePlan.Create(definition, schema);
        var (minimums, _) = await RetentionAsync(connection, tx, plan, after, token, gaps);
        try { await CheckDdlAsync(connection, tx, plan, after.Lsn, head.Lsn, token); }
        catch (ReinitializationRequiredException ddl) { gaps.Add(ddl.Message); }
        return new RecoverySource(schema, head.Lsn, minimums, gaps);
    }
}

public sealed partial class ReplicationEngine
{
    internal const string SubscriberHistoryMismatch =
        "The distributor and destination histories do not match. Check retention and restores.";

    internal Task<RecoveryReview> ReviewRecoveryAsync(PipelineDefinition pipeline, CancellationToken token) =>
        InspectRecoveryAsync(pipeline, null, token);

    internal Task<RecoveryReview> RepairCheckpointAsync(RecoveryReview approved, CancellationToken token)
    {
        if (approved.Step != RecoveryStep.Repair || approved.Definition.Distributor is null || !approved.Target.Paused)
            throw new ReplicationException("A paused subscriber and a verified recovery plan are required.");
        return InspectRecoveryAsync(approved.Definition, approved, token);
    }

    private async Task<RecoveryReview> InspectRecoveryAsync(PipelineDefinition pipeline, RecoveryReview? approved,
        CancellationToken token)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(60));
        token = deadline.Token;
        var repair = approved is not null;
        await using var db = await connections.Target(pipeline.Target).OpenConnectionAsync(token);
        var target = new PostgresTarget(db, pipeline.Id);
        if (repair && !await target.TryLockAsync(token))
            throw new ReplicationException("Destination is busy. Refresh the recovery review and try again.");

        try
        {
            await using var tx = await db.BeginTransactionAsync(IsolationLevel.RepeatableRead, token);
            await PrepareRecoveryAsync(db, repair, token);
            var state = await target.ReadStateAsync(tx, forUpdate: repair, token);
            if (state.Checkpoint is not { } checkpoint || state.Signature is null)
                throw new ReplicationException("No signed target checkpoint. Restore destination rows and metadata together. For a new pipeline, use Initialize.");
            await CheckOwnershipAsync(db, pipeline, token);

            await using var queue = pipeline.Distributor is { } name ? await OpenDistributorAsync(name, token) : null;
            // A publisher may commit between opening the transaction and acquiring the stream
            // lock. Read its latest floor after taking the lock when changing retention.
            var isolation = repair ? IsolationLevel.ReadCommitted : IsolationLevel.RepeatableRead;
            await using var streamTx = queue is null ? null : await queue.BeginTransactionAsync(isolation, token);
            StreamState? stream = null;
            PostgresDistributor? store = null;
            IReadOnlyList<RecoveryPeer> subscribers = [];
            if (queue is not null)
            {
                await PrepareRecoveryAsync(queue, repair, token);
                await CheckSeparateAsync(queue, db, token);
                store = new PostgresDistributor(queue, pipeline);
                if (repair && !await store.LockAsync(false, token))
                    throw new ReplicationException("Capture is busy. Refresh the recovery review and try again.");
                stream = await store.ReadAsync(token)
                    ?? throw new ReplicationException("The stream is missing. Restore the distributor before recovery.");
                subscribers = await ReadSubscribersAsync(queue, pipeline, token);
            }

            var source = await Source(pipeline.Source).ReviewAsync(pipeline, stream?.Captured ?? checkpoint, token);
            if (stream is not null && SqlServerSource.Signature(stream.Schema, pipeline) != SqlServerSource.Signature(source.Schema, pipeline))
                throw new ReplicationException("Source lineage or capture schema differs from the distributor. Verify the database GUID and recovery fork. Use a new stream for a changed source.");
            var bound = (await BindSchemaAsync(pipeline, source.Schema, target, tx, token)).RequireSignature(state.Signature);

            var proven = true;
            if (stream is not null && checkpoint.Lsn >= stream.Floor)
            {
                proven = await CheckReplayPathAsync(queue!, pipeline, stream, checkpoint.Lsn, token);
                if (checkpoint.Lsn < stream.Captured.Lsn)
                {
                    // Verify the first payload using the real replay decoder. All subsequent
                    // checksums and shapes are enforced transaction by transaction on delivery.
                    var next = await store!.NextAsync(bound, checkpoint.Lsn, stream.Captured.Lsn, token);
                    (next as object as IDisposable)?.Dispose();
                }
            }
            var review = RecoveryReview.Assess(pipeline, state, stream, source, subscribers, proven);
            if (approved is null) return review;
            if (review.Step != RecoveryStep.Repair || review.Fingerprint(0) != approved.Fingerprint(0))
                throw new ReplicationException("The recovery plan changed. Review the current checkpoint before retrying.");

            // The destination is authoritative. Make retention more conservative first.
            // A crash in between commits leaves the destination paused, with its existing
            // warning. Rechecking the equal acknowledgement safely finishes the repair.
            await PinRestoredCheckpointAsync(queue!, review, token);
            await streamTx!.CommitAsync(token);
            await ClearHistoryWarningAsync(db, review, token);
            await tx.CommitAsync(token);
            logger.LogInformation("Recovered paused subscriber {PipelineId} at {Checkpoint}", pipeline.Id, checkpoint.Lsn);
            return review;
        }
        finally
        {
            if (repair) await target.UnlockAsync();
        }
    }

    private static async Task PrepareRecoveryAsync(NpgsqlConnection db, bool repair, CancellationToken token)
    {
        var statement = repair ? "SET LOCAL synchronous_commit = on" : "SET TRANSACTION READ ONLY";
        await using var command = new NpgsqlCommand(statement + "; SET LOCAL lock_timeout = '5s'; SELECT pg_is_in_recovery()", db);
        if (await command.ExecuteScalarAsync(token) is not false)
            throw new ReplicationException("Connect the recovery check to the writable PostgreSQL primary.");
    }

    private static async Task CheckOwnershipAsync(NpgsqlConnection db, PipelineDefinition pipeline, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            SELECT target_schema, target_table FROM data_replicator.table_ownership WHERE pipeline_id=$1
            """, db);
        command.Parameters.AddWithValue(pipeline.Id);
        await using var rows = await command.ExecuteReaderAsync(token);
        var mapped = pipeline.Tables.Select(t => (t.TargetSchema, t.TargetTable)).ToHashSet();
        while (await rows.ReadAsync(token)) mapped.Remove((rows.GetString(0), rows.GetString(1)));
        if (mapped.Count != 0)
            throw new ReplicationException("Destination table ownership is incomplete. Restore metadata and data from the same backup.");
    }

    private static async Task<List<RecoveryPeer>> ReadSubscribersAsync(NpgsqlConnection db, PipelineDefinition pipeline, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            SELECT consumer_id, snapshot_lsn, applied_lsn FROM data_replicator_distributor.consumers
            WHERE stream_id=$1 AND enabled ORDER BY consumer_id
            """, db);
        command.Parameters.AddWithValue(pipeline.EffectiveStreamId);
        await using var rows = await command.ExecuteReaderAsync(token);
        var result = new List<RecoveryPeer>();
        Lsn? PositionAt(int index) => rows.IsDBNull(index) ? null : new Lsn(rows.GetFieldValue<byte[]>(index));
        while (await rows.ReadAsync(token)) result.Add(new(rows.GetGuid(0), PositionAt(1), PositionAt(2)));
        return result;
    }

    internal static async Task<bool> CheckReplayPathAsync(NpgsqlConnection db, PipelineDefinition pipeline,
        StreamState stream, Lsn applied, CancellationToken token)
    {
        if (applied > stream.Captured.Lsn) return stream.Snapshot == applied;
        // LSNs are sparse. A validation or snapshot boundary can fall between stored commits.
        // Scan only sequence metadata, never buffer a backlog of payloads in the web process.
        await using var command = new NpgsqlCommand("""
            WITH path AS (
                SELECT previous_lsn, commit_lsn, sequence_number,
                       lag(commit_lsn) OVER w AS predecessor, lag(sequence_number) OVER w AS prior_number
                FROM data_replicator_distributor.transactions
                WHERE stream_id=$1 AND commit_lsn>$2
                WINDOW w AS (ORDER BY commit_lsn)
            )
            SELECT
                ($2 IN (s.floor_lsn, s.captured_lsn)
                 OR EXISTS (SELECT FROM data_replicator_distributor.transactions WHERE stream_id=$1 AND commit_lsn=$2)
                 OR EXISTS (SELECT FROM data_replicator_distributor.markers WHERE stream_id=$1 AND consumer_id=$3 AND upper_lsn=$2)),
                NOT EXISTS (SELECT FROM path WHERE
                   sequence_number IS NULL OR sequence_number < 1 OR previous_lsn IS NULL OR commit_lsn > s.captured_lsn
                   OR (predecessor IS NULL AND previous_lsn <> greatest(s.floor_lsn, (
                       SELECT t.commit_lsn FROM data_replicator_distributor.transactions t
                       WHERE t.stream_id=$1 AND t.commit_lsn<=$2 ORDER BY t.commit_lsn DESC LIMIT 1)))
                   OR (predecessor IS NOT NULL AND (previous_lsn <> predecessor OR prior_number + 1 <> sequence_number)))
                AND ($2=s.captured_lsn OR EXISTS (SELECT FROM path WHERE commit_lsn=s.captured_lsn AND sequence_number=s.captured_sequence))
            FROM data_replicator_distributor.streams s WHERE stream_id=$1
            """, db);
        command.Parameters.AddWithValue(pipeline.EffectiveStreamId);
        command.Parameters.AddWithValue(applied.ToArray());
        command.Parameters.AddWithValue(pipeline.Id);
        await using var row = await command.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token) || !row.GetBoolean(1))
            throw new DataIntegrityException("Distributor sequence gap. Restore the stream before resuming. No checkpoint was moved.");
        return row.GetBoolean(0);
    }

    private static async Task PinRestoredCheckpointAsync(NpgsqlConnection db, RecoveryReview review, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            UPDATE data_replicator_distributor.consumers c
            SET applied_lsn=$3, applied_at=clock_timestamp(), apply_node=$5
            FROM data_replicator_distributor.streams s
            WHERE c.stream_id=$1 AND c.consumer_id=$2 AND c.enabled AND c.applied_lsn=$4 AND c.applied_lsn>=$3
              AND c.snapshot_lsn<=$3 AND s.stream_id=c.stream_id AND $3 BETWEEN s.floor_lsn AND s.captured_lsn
            """, db);
        command.Parameters.AddWithValue(review.Definition.EffectiveStreamId);
        command.Parameters.AddWithValue(review.Definition.Id);
        command.Parameters.AddWithValue(review.Target.Checkpoint!.Lsn.ToArray());
        command.Parameters.AddWithValue(review.Stream!.Acknowledged!.Value.ToArray());
        command.Parameters.AddWithValue(Environment.MachineName);
        if (await command.ExecuteNonQueryAsync(token) != 1)
            throw new ReplicationException("Unable to pin the restored checkpoint. Recheck the stream and retention.");
    }

    private static async Task ClearHistoryWarningAsync(NpgsqlConnection db, RecoveryReview review, CancellationToken token)
    {
        if (review.Target.ReinitializeReason is null) return;
        await using var command = new NpgsqlCommand("""
            UPDATE data_replicator.pipeline_state
            SET reinitialize_reason=NULL, last_error=CASE WHEN last_error=$4 THEN NULL ELSE last_error END
            WHERE pipeline_id=$1 AND paused AND applied_lsn=$2 AND binding_signature=$3 AND reinitialize_reason=$4
            """, db);
        command.Parameters.AddWithValue(review.Definition.Id);
        command.Parameters.AddWithValue(review.Target.Checkpoint!.Lsn.ToArray());
        command.Parameters.AddWithValue(review.Target.Signature!);
        command.Parameters.AddWithValue(SubscriberHistoryMismatch);
        if (await command.ExecuteNonQueryAsync(token) != 1)
            throw new ReplicationException("The target warning changed. Verify the result before retrying.");
    }
}
