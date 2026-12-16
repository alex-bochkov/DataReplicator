using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Replication;

public sealed partial class ReplicationEngine
{
    // No apply lock, live writes, checkpoint changes or distributor acks.
    // Let the normal subscriber pass the SQL watermark and freeze a target
    // snapshot at the actual LSN it reached, even if it overshot the fence.
    internal async Task<ReconciliationStatus?> ReconcileAsync(PipelineDefinition definition, CancellationToken token)
    {
        var options = settings.Value;
        if (options.ReconciliationMinutes == 0) return null;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(TimeSpan.FromSeconds(options.MarkerTimeoutSeconds + options.CommandTimeoutSeconds));
        try
        {
            return await CheckPageAsync(definition, options, timeout.Token);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            throw new ReplicationException("The check timed out. Verify CDC progress, target lag and the page size.");
        }
    }

    private async Task<ReconciliationStatus?> CheckPageAsync(PipelineDefinition definition,
        ReplicationOptions options, CancellationToken token)
    {
        // Never wait for apply while occupying its last pool slot. A check
        // holds one target session and uses at most two source sessions.
        var postgres = DatabaseConnections.Postgres(
            options.Connection(EndpointKind.Target, definition.Target), options.CommandTimeoutSeconds);
        postgres.Pooling = false;
        await using var db = new NpgsqlConnection(postgres.ConnectionString);
        await db.OpenAsync(token);
        var target = new PostgresTarget(db, definition.Id);
        var state = await target.ReadStateAsync(null, false, token);
        if (!CanCheck(state)) return null;
        await ReconciliationStore.EnsureAsync(db, token);
        var sql = new SqlConnectionStringBuilder(options.Connection(EndpointKind.Source, definition.Source))
        {
            Pooling = false
        };
        using var isolated = new DatabaseConnections(Options.Create(options with
        {
            Sources = new() { [definition.Source] = sql.ConnectionString }
        }));
        var source = new SqlServerSource(isolated, definition.Source, options);
        var bound = await BindRunningAsync(definition, source, target, state.Signature, token);
        await using var fence = await source.StartFenceAsync(bound, token);
        var upper = await source.WaitForUpperAsync(fence, token);
        while (state.Checkpoint!.Lsn < upper.Lsn)
        {
            await Task.Delay(500, token);
            state = await target.ReadStateAsync(null, false, token);
            if (!CanCheck(state)) return null;
        }

        await using var tx = await target.BeginValidationAsync(token);
        // Independent of the bigint lock used by apply. The repeatable-read
        // upsert also rejects a stale cursor if another checker just committed.
        await using (var claim = new NpgsqlCommand(
            "SELECT pg_catalog.pg_try_advisory_xact_lock(44529687, hashtext($1))", db, tx))
        {
            claim.Parameters.AddWithValue(definition.Id.ToString("N"));
            if (await claim.ExecuteScalarAsync(token) is not true) return null;
        }
        state = await target.ReadStateAsync(tx, false, token);
        if (!CanCheck(state)) return null;
        var checkpoint = state.Checkpoint!;
        if (state.Signature != bound.Signature || checkpoint.Lsn < upper.Lsn)
            throw new ReplicationException("The target binding or checkpoint changed before comparison.");
        var (progress, history) = await ReconciliationStore.ReadAsync(db, tx, bound, token);
        var cursor = progress.Tables[progress.Index];
        var table = bound.Tables[progress.Index] with { Index = 0 };
        await using (var takeLock = new NpgsqlCommand($"LOCK TABLE {table.LiveSql} IN ACCESS SHARE MODE", db, tx))
            await takeLock.ExecuteNonQueryAsync(token);
        var current = await target.InspectAsync(table.Mapping, tx, token);
        if (BoundPipeline.Fingerprint(current) != BoundPipeline.Fingerprint(table.Target))
            throw new ReplicationException("The target table changed before comparison.");

        var keys = new ReconciliationKeys(table, options.ReconciliationRows, options.CommandTimeoutSeconds,
            options.WindowMiB * 1024L * 1024);
        var next = await keys.StageAsync(fence, target, tx, cursor, token);
        await ReplayPageAsync(bound, table, target, tx, source, fence.Lower, checkpoint, token);
        var result = await ComparePageAsync(db, tx, table, checkpoint, cursor.Pass,
            next.Source.Length == 0 && next.Target.Length == 0, token);
        progress = progress.Advance(cursor.Advance(next.Source, next.Target, result.Matches));
        var status = await ReconciliationStore.SaveAsync(db, tx, bound, progress, result, history, token);
        await tx.CommitAsync(token);
        return status;
    }

    private static bool CanCheck(PipelineState state) =>
        state is { Checkpoint: not null, Paused: false, ReinitializeReason: null, LastError: null };

    private static async Task ReplayPageAsync(BoundPipeline bound, BoundTable table, PostgresTarget target,
        NpgsqlTransaction tx, SqlServerSource source, Position lower, Position checkpoint, CancellationToken token)
    {
        // Retain the full lineage signature, but read overlap only for this
        // mapping. Reuse the snapshot loader's private upsert/key-move logic.
        var selected = bound with { Tables = [table], InsertOrder = [table] };
        var counts = new long[1];
        var through = lower;
        while (through.Lsn < checkpoint.Lsn)
        {
            using var window = await source.ReadWindowAsync(selected, through, checkpoint.Lsn, token);
            if (window.Head.Lsn < checkpoint.Lsn || window.Through.Lsn <= through.Lsn || window.Through.Lsn > checkpoint.Lsn)
                throw new ReplicationException("CDC no longer covers the comparison window. The cursor was preserved.");
            foreach (var changes in window.Transactions)
                await target.ReconcileStageAsync(selected, changes, counts, tx, token);
            through = window.Through;
        }
        if (through != checkpoint)
            throw new ReplicationException("The SQL Server commit no longer matches the target checkpoint.");
    }

    private static async Task<ReconciliationResult> ComparePageAsync(NpgsqlConnection db, NpgsqlTransaction tx,
        BoundTable table, Position checkpoint, long pass, bool complete, CancellationToken token)
    {
        var first = Identifiers.Pg(table.Columns[table.KeyIndexes[0]].Target.Name);
        var comparisons = table.Columns.Select(column =>
        {
            var name = Identifiers.Pg(column.Target.Name);
            // Compare actual text even under a nondeterministic target collation.
            var collation = column.Target.Type is "text" or "varchar" ? " COLLATE \"C\"" : "";
            return $"s.{name}{collation} IS DISTINCT FROM t.{name}{collation}";
        });
        var equalKeys = string.Join(" AND ", table.KeyIndexes.Select(i =>
        {
            var name = Identifiers.Pg(table.Columns[i].Target.Name);
            return $"k.{name} = t.{name}";
        }));
        // Only count the original union of the two key pages. Replay can
        // introduce unrelated keys and remove rows already in both pages.
        await using var command = new NpgsqlCommand($"""
            SELECT count(*),
                count(*) FILTER (WHERE s.{first} IS NOT NULL AND t.{first} IS NULL),
                count(*) FILTER (WHERE s.{first} IS NULL AND t.{first} IS NOT NULL),
                count(*) FILTER (WHERE s.{first} IS NOT NULL AND t.{first} IS NOT NULL
                    AND ({string.Join(" OR ", comparisons)}))
            FROM pg_temp.dr_compared AS k
            LEFT JOIN {table.StageSql} AS s USING ({table.KeyColumns})
            LEFT JOIN {table.LiveSql} AS t ON {equalKeys}
            """, db, tx);
        await using var reader = await command.ExecuteReaderAsync(token);
        await reader.ReadAsync(token);
        return new(DateTime.UtcNow, table.Mapping.TargetName, checkpoint.Lsn.ToString(), pass,
            complete, reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3));
    }
}
