using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Replication;

public sealed record ReconciliationStatus(
    DateTime CheckedUtc, int? OpenTables, string? Error, string? LastTable = null);

public sealed record ReconciliationResult(
    DateTime CheckedUtc, string Table, string Checkpoint, long Pass, bool Complete,
    long Keys, long Missing, long Extra, long Changed)
{
    public bool Matches => Missing == 0 && Extra == 0 && Changed == 0;
}

// These key values never enter the cluster snapshots, logs or browser.
// Null means the beginning of the index. An empty key marks its end.
internal sealed record PageCursor(byte[]? Source = null, byte[]? Target = null, long Pass = 1,
    bool Dirty = false, bool Open = false)
{
    public PageCursor Advance(byte[] source, byte[] target, bool matched)
    {
        var dirty = Dirty || !matched;
        // A single good page must never clear a difference from an earlier page.
        return source.Length == 0 && target.Length == 0
            ? new(Pass: Pass + 1, Open: dirty)
            : new(source, target, Pass, dirty, Open || dirty);
    }
}

internal sealed record ReconciliationProgress(string Signature, int Index, PageCursor[] Tables)
{
    public static ReconciliationProgress Start(BoundPipeline pipeline) =>
        new(pipeline.Signature, 0, pipeline.Tables.Select(_ => new PageCursor()).ToArray());

    public ReconciliationProgress Advance(PageCursor page)
    {
        var copy = (PageCursor[])Tables.Clone();
        copy[Index] = page;
        return this with { Index = (Index + 1) % Tables.Length, Tables = copy };
    }
}

internal static class ReconciliationStore
{
    internal static async Task<bool> ExistsAsync(NpgsqlConnection db, CancellationToken token)
    {
        await using var command = new NpgsqlCommand(
            "SELECT to_regclass('data_replicator.reconciliation') IS NOT NULL", db);
        return await command.ExecuteScalarAsync(token) is true;
    }

    internal static async Task EnsureAsync(NpgsqlConnection db, CancellationToken token)
    {
        if (await ExistsAsync(db, token)) return;
        await using var tx = await db.BeginTransactionAsync(token);
        await using var command = new NpgsqlCommand("""
            SELECT pg_catalog.pg_advisory_xact_lock(4452968787691197275);
            CREATE TABLE IF NOT EXISTS data_replicator.reconciliation (
                pipeline_id uuid PRIMARY KEY REFERENCES data_replicator.pipeline_state(pipeline_id),
                progress jsonb NOT NULL,
                history jsonb NOT NULL,
                open_tables text[] NOT NULL
            );
            """, db, tx);
        await command.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
    }

    internal static async Task<(ReconciliationProgress Progress, ReconciliationResult[] History)> ReadAsync(
        NpgsqlConnection db, NpgsqlTransaction tx, BoundPipeline bound, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            SELECT progress::text, history::text FROM data_replicator.reconciliation
            WHERE pipeline_id = $1
            """, db, tx);
        command.Parameters.AddWithValue(bound.Definition.Id);
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token)) return (ReconciliationProgress.Start(bound), []);
        var saved = JsonSerializer.Deserialize<ReconciliationProgress>(reader.GetString(0))!;
        return (saved.Signature == bound.Signature ? saved : ReconciliationProgress.Start(bound),
            JsonSerializer.Deserialize<ReconciliationResult[]>(reader.GetString(1))!);
    }

    internal static async Task<ReconciliationStatus> SaveAsync(NpgsqlConnection db, NpgsqlTransaction tx,
        BoundPipeline bound, ReconciliationProgress progress, ReconciliationResult result,
        ReconciliationResult[] history, CancellationToken token)
    {
        var open = bound.Tables.Where(t => progress.Tables[t.Index].Open).Select(t => t.Mapping.TargetName).ToArray();
        await using var command = new NpgsqlCommand("""
            INSERT INTO data_replicator.reconciliation (pipeline_id, progress, history, open_tables)
            VALUES ($1,$2,$3,$4)
            ON CONFLICT (pipeline_id) DO UPDATE
            SET progress = excluded.progress, history = excluded.history, open_tables = excluded.open_tables
            """, db, tx);
        command.Parameters.AddWithValue(bound.Definition.Id);
        command.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(progress));
        command.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(history.Prepend(result).Take(100)));
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, open);
        await command.ExecuteNonQueryAsync(token);
        return new(result.CheckedUtc, open.Length, null, result.Table);
    }

    // Project only the public counts and table names. Even an authenticated
    // dashboard user must never receive the primary key cursor.
    internal static async Task<(string[] Open, ReconciliationResult[] History)> HistoryAsync(
        NpgsqlConnection db, Guid id, CancellationToken token)
    {
        if (!await ExistsAsync(db, token)) return ([], []);
        await using var command = new NpgsqlCommand(
            "SELECT open_tables, history::text FROM data_replicator.reconciliation WHERE pipeline_id=$1", db);
        command.Parameters.AddWithValue(id);
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token)) return ([], []);
        return (reader.GetFieldValue<string[]>(0), JsonSerializer.Deserialize<ReconciliationResult[]>(reader.GetString(1))!);
    }
}
