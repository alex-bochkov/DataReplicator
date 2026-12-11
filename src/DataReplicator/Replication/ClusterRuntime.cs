using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Replication;

// The control session elects one scheduler. Each write also requires its own
// physical database lock and checkpoint comparison, including during takeover.
internal static class ClusterRuntime
{
    private const long Scheduler = 4452968787691197276;
    public static async Task EnsureAsync(NpgsqlConnection db, CancellationToken token)
    {
        await using var tx = await db.BeginTransactionAsync(token);
        await using var command = new NpgsqlCommand("""
            SELECT pg_advisory_xact_lock(4452968787691197277);
            CREATE TABLE IF NOT EXISTS data_replicator_control.runtime (
                pipeline_id uuid PRIMARY KEY,
                status jsonb,
                updated_at timestamptz,
                node_id uuid,
                action text,
                dispatched boolean NOT NULL DEFAULT false,
                interrupted boolean NOT NULL DEFAULT false
            );
            """, db, tx);
        await command.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
    }

    public static async Task<bool> TryLeadAsync(NpgsqlConnection db, CancellationToken token)
    {
        await using var cmd = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", db);
        cmd.Parameters.AddWithValue(Scheduler);
        return await cmd.ExecuteScalarAsync(token) is true;
    }

    public static async Task HeartbeatAsync(NpgsqlConnection db, CancellationToken token)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT EXISTS (SELECT FROM pg_catalog.pg_locks
                WHERE pid=pg_backend_pid() AND locktype='advisory' AND granted AND objsubid=1
                AND classid::bigint=($1 >> 32) AND objid::bigint=($1 & 4294967295))
            """, db);
        cmd.Parameters.AddWithValue(Scheduler);
        if (await cmd.ExecuteScalarAsync(token) is not true)
            throw new ReplicationException("The control session lost its leadership lock.");
    }

    public static async Task RecoverAsync(NpgsqlConnection db, CancellationToken token)
    {
        // Retry safe state changes. Never repeat a destructive snapshot just
        // because the prior leader died between publish and status reporting.
        await using var cmd = new NpgsqlCommand("""
            UPDATE data_replicator_control.runtime SET dispatched=false,
                interrupted=action IN ('Initialize','Validate'),
                action=CASE WHEN action IN ('Pause','Resume') THEN action END
            WHERE dispatched
            """, db);
        await cmd.ExecuteNonQueryAsync(token);
    }

    internal const string Interruption = "An action was interrupted by failover. Verify its result before retrying.";

    public static async Task<List<Guid>> InterruptedAsync(NpgsqlConnection db, CancellationToken token)
    {
        var results = new List<Guid>();
        await using var cmd = new NpgsqlCommand(
            "SELECT pipeline_id FROM data_replicator_control.runtime WHERE interrupted", db);
        await using var rows = await cmd.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token)) results.Add(rows.GetGuid(0));
        return results;
    }

    public static async Task<bool> QueueAsync(NpgsqlConnection db, Guid pipeline, PipelineAction action, Guid node, CancellationToken token)
    {
        await using var tx = await db.BeginTransactionAsync(token);
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO data_replicator_control.runtime AS r (pipeline_id, action) VALUES ($1,$2)
            ON CONFLICT (pipeline_id) DO UPDATE SET action=excluded.action, interrupted=false
            WHERE r.action IS NULL AND NOT r.dispatched
            """, db, tx);
        cmd.Parameters.AddWithValue(pipeline);
        cmd.Parameters.AddWithValue(action.ToString());
        if (await cmd.ExecuteNonQueryAsync(token) != 1) return false;
        await using var audit = new NpgsqlCommand("""
            INSERT INTO data_replicator_control.audit(node_id,revision,operation)
            SELECT $1, revision, $2 FROM data_replicator_control.catalog WHERE singleton
            """, db, tx);
        audit.Parameters.AddWithValue(node);
        audit.Parameters.AddWithValue($"Request {action} on {pipeline}");
        await audit.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
        return true;
    }

    public static async Task<PipelineAction?> PublishAsync(NpgsqlConnection db, Guid pipeline, Guid node, PipelineView view,
        bool completed, CancellationToken token)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO data_replicator_control.runtime AS r(pipeline_id, node_id, updated_at, status)
            VALUES ($1,$2,clock_timestamp(),$3)
            ON CONFLICT(pipeline_id) DO UPDATE SET node_id=excluded.node_id, updated_at=excluded.updated_at,
                status=excluded.status, action=CASE WHEN $4 THEN NULL ELSE r.action END,
                dispatched=CASE WHEN $4 THEN false ELSE r.dispatched OR (r.action IS NOT NULL AND $5) END
            RETURNING action,dispatched
            """, db);
        cmd.Parameters.AddWithValue(pipeline);
        cmd.Parameters.AddWithValue(node);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(view));
        cmd.Parameters.AddWithValue(completed);
        cmd.Parameters.AddWithValue(!view.IsBusy);
        await using var row = await cmd.ExecuteReaderAsync(token);
        if (await row.ReadAsync(token) && !row.IsDBNull(0) && row.GetBoolean(1) && !view.IsBusy)
            return Enum.Parse<PipelineAction>(row.GetString(0));
        return null;
    }

    public static async Task<Dictionary<Guid, PipelineView>> ReadAsync(NpgsqlConnection db, CancellationToken token)
    {
        var result = new Dictionary<Guid, PipelineView>();
        await using var cmd = new NpgsqlCommand("""
            SELECT pipeline_id, status::text, updated_at < now()-interval '15 seconds', interrupted
            FROM data_replicator_control.runtime WHERE status IS NOT NULL
            """, db);
        await using var row = await cmd.ExecuteReaderAsync(token);
        while (await row.ReadAsync(token))
        {
            var view = JsonSerializer.Deserialize<PipelineView>(row.GetString(1))!;
            if (row.GetBoolean(2)) view = view with { Phase = PipelinePhase.Waiting, Error = "No recent update from the active worker." };
            if (row.GetBoolean(3)) view = view with { ActionError = Interruption };
            result.Add(row.GetGuid(0), view);
        }
        return result;
    }
}
