using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Replication;

// A review is evidence about a blocked capture window, never an instruction to
// execute DDL. The same stream can feed differently named destination tables.
internal sealed record SchemaFinding(string Capture, string Change, string Action);
internal sealed record SchemaObservation(string After, string? DdlLsn, DateTime ObservedAt, SchemaFinding[] Findings);

internal static class SchemaReview
{
    internal sealed record History(string Capture, Lsn Position, bool TypeChanged);
    internal sealed record Uncaptured(string Capture, string Column, string Type, bool Nullable);

    public static async Task<bool> RecordAsync(NpgsqlConnection db, DatabaseConnections connections,
        PipelineDefinition pipeline, StreamState state, SourceSchema current, CancellationToken token)
    {
        var expected = state.Schema;
        var findings = Compare(pipeline, expected, current);
        var active = expected.Tables.Where(t =>
            pipeline.Tables.Any(m => m.CaptureInstance == t.CaptureInstance) &&
            current.Tables.Any(c => c.CaptureInstance == t.CaptureInstance &&
                                    c.ChangeId == t.ChangeId && c.SourceId == t.SourceId)).ToArray();
        List<History> history = [];
        if (active.Length > 0 && expected.DatabaseId == current.DatabaseId && expected.RecoveryFork == current.RecoveryFork)
        {
            await using var sql = connections.Source(pipeline.Source);
            await sql.OpenAsync(token);
            var events = await InspectHistoryAsync(sql, active, state.Captured.Lsn, token);
            history = events.History;
            if (history.Count > 0 || findings.Count > 0)
                AddHistory(findings, history, events.Outside);
        }

        if (findings.Count == 0) return false;
        return await SaveAsync(db, pipeline.EffectiveStreamId, state.Captured.Lsn,
            history.FirstOrDefault()?.Position, findings, token);
    }

    // Compare mapped captures by identity. A legacy schema may contain an
    // additional marker capture that is unrelated to the subscribed tables.
    internal static List<SchemaFinding> Compare(PipelineDefinition pipeline, SourceSchema expected, SourceSchema current)
    {
        var findings = new List<SchemaFinding>();
        if (expected.DatabaseId != current.DatabaseId || expected.RecoveryFork != current.RecoveryFork)
        {
            findings.Add(new("Stream", "The database identity or recovery fork changed.",
                "Verify restore history before selecting a new source lineage. Do not advance the checkpoint."));
            return findings;
        }

        foreach (var mapping in pipeline.Tables)
        {
            var capture = mapping.CaptureInstance;
            var old = expected.Tables.Single(t => t.CaptureInstance == capture);
            var live = current.Tables.SingleOrDefault(t => t.CaptureInstance == capture);
            if (live is null || old.ChangeId != live.ChangeId || old.SourceId != live.SourceId)
            {
                findings.Add(new(capture, live is null ? "The capture instance is missing or inaccessible."
                    : "The source or CDC table has a different object ID.",
                    "Verify read permissions and capture history. A replaced instance needs a new binding and a verified snapshot."));
                continue;
            }
            if (old.Schema != live.Schema || old.Name != live.Name)
                findings.Add(new(capture, $"Table moved from {old.DisplayName} to {live.DisplayName}.",
                    "Review table identity and all subscriber mappings before migration."));
            if (old.KeyColumns != live.KeyColumns || old.CommandIdAvailable != live.CommandIdAvailable)
                findings.Add(new(capture, "The primary key shape or CDC command ordering metadata changed.",
                    "Verify the full primary key and CDC command IDs before rebuilding the stream."));
            var prior = old.Columns.ToDictionary(c => c.Name, StringComparer.Ordinal);
            var observed = live.Columns.ToDictionary(c => c.Name, StringComparer.Ordinal);
            foreach (var name in prior.Keys.Union(observed.Keys, StringComparer.Ordinal).Order(StringComparer.Ordinal))
            {
                prior.TryGetValue(name, out var before);
                observed.TryGetValue(name, out var after);
                if (before == after) continue;
                var change = before is null ? $"Captured column {name} appeared with {Describe(after!)}."
                    : after is null ? $"Captured column {name} is missing or was renamed."
                    : $"Column {name} changed from {Describe(before)} to {Describe(after)}.";
                var mapped = mapping.Columns.Any(m => m.Source == name);
                findings.Add(new(capture, change, mapped
                    ? "Review target types and key mappings on every subscriber. Plan the migration and validate a fresh snapshot."
                    : "This column is outside the mapped projection. Review the new capture shape before rebinding."));
            }
        }
        return findings;
    }

    private static string Describe(SourceColumn c) =>
        $"{c.Type} (bytes {c.Length}, precision {c.Precision}, scale {c.Scale}, {(c.Nullable ? "nullable" : "required")}, " +
        $"key position {c.KeyOrder}, ordinal {c.Ordinal}, computed {c.Computed}, collation {c.Collation ?? "none"}, " +
        $"CDC {c.ChangeType ?? "missing"} length {c.ChangeLength} precision {c.ChangePrecision} scale {c.ChangeScale})";

    // The existing CDC projection cannot tell whether an omitted column was
    // newly added. Label it as currently uncovered, never infer an ADD or rename.
    internal static void AddHistory(List<SchemaFinding> findings, List<History> history, List<Uncaptured> outside)
    {
        foreach (var entry in history)
        {
            var description = entry.TypeChanged ? "Captured type change" : "Source DDL";
            findings.Add(new(entry.Capture, $"{description} at {entry.Position}.",
                "Inspect the source migration at this commit and compare every target. Monitor CDC retention while capture is blocked."));
        }
        var affected = findings.Select(f => f.Capture).ToHashSet(StringComparer.Ordinal);
        foreach (var column in outside.Where(c => affected.Contains(c.Capture)))
            findings.Add(new(column.Capture,
                $"{column.Column} ({column.Type}, {(column.Nullable ? "nullable" : "required")}) is outside this CDC capture.",
                "A target column alone cannot receive these values. To include them, use a capture that exposes the column and backfill the destination."));
    }

    private static async Task<(List<History> History, List<Uncaptured> Outside)> InspectHistoryAsync(
        SqlConnection sql, SourceTable[] tables, Lsn after, CancellationToken token)
    {
        // Fetch only metadata. The original statement could contain literals,
        // so it is neither requested nor stored in the distributor.
        var ids = string.Join(", ", tables.Select((_, index) => $"@id{index}"));
        await using var command = new SqlCommand($"""
            SELECT ct.capture_instance, h.ddl_lsn, h.required_column_update
            FROM cdc.change_tables ct
            CROSS APPLY (
                SELECT TOP (1) ddl_lsn, required_column_update
                FROM cdc.ddl_history d
                WHERE d.object_id = ct.object_id AND d.source_object_id = ct.source_object_id AND ddl_lsn > @after
                ORDER BY ddl_lsn, required_column_update DESC
            ) h
            WHERE ct.object_id IN ({ids})
            ORDER BY h.ddl_lsn, ct.capture_instance;

            SELECT ct.capture_instance, c.name, TYPE_NAME(c.user_type_id), c.is_nullable
            FROM cdc.change_tables ct
            JOIN sys.columns c ON c.object_id = ct.source_object_id
            WHERE ct.object_id IN ({ids})
              AND NOT EXISTS (SELECT 1 FROM cdc.captured_columns cc
                  WHERE cc.object_id = ct.object_id AND cc.column_id = c.column_id AND cc.column_name = c.name)
            ORDER BY ct.capture_instance, c.column_id;
            """, sql);
        command.Parameters.Add("@after", SqlDbType.Binary, 10).Value = after.ToArray();
        for (var index = 0; index < tables.Length; index++)
            command.Parameters.Add($"@id{index}", SqlDbType.Int).Value = tables[index].ChangeId;
        var history = new List<History>();
        var outside = new List<Uncaptured>();
        await using var rows = await command.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token))
            history.Add(new(rows.GetString(0), new Lsn(rows.GetFieldValue<byte[]>(1)), !rows.IsDBNull(2) && rows.GetBoolean(2)));
        await rows.NextResultAsync(token);
        while (await rows.ReadAsync(token))
            outside.Add(new(rows.GetString(0), rows.GetString(1), rows.IsDBNull(2) ? "unknown" : rows.GetString(2), rows.GetBoolean(3)));
        return (history, outside);
    }

    internal static async Task<bool> SaveAsync(NpgsqlConnection db, Guid stream, Lsn after, Lsn? ddl,
        List<SchemaFinding> findings, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO data_replicator_distributor.schema_reviews
                (stream_id, after_lsn, fingerprint, ddl_lsn, details)
            VALUES ($1,$2,$3,$4,$5)
            ON CONFLICT (stream_id, after_lsn, fingerprint) DO NOTHING
            """, db);
        command.Parameters.AddWithValue(stream);
        command.Parameters.AddWithValue(after.ToArray());
        command.Parameters.AddWithValue(BoundPipeline.Fingerprint(findings));
        command.Parameters.AddWithValue(NpgsqlDbType.Bytea, (object?)ddl?.ToArray() ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlDbType.Jsonb, JsonSerializer.Serialize(findings));
        return await command.ExecuteNonQueryAsync(token) == 1;
    }

    public static async Task<List<SchemaObservation>> ReadAsync(NpgsqlConnection db, Guid stream, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("""
            SELECT after_lsn, ddl_lsn, observed_at, details::text
            FROM data_replicator_distributor.schema_reviews WHERE stream_id=$1
            ORDER BY observed_at DESC, fingerprint LIMIT 20
            """, db);
        command.Parameters.AddWithValue(stream);
        var result = new List<SchemaObservation>();
        await using var rows = await command.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token))
            result.Add(new(new Lsn(rows.GetFieldValue<byte[]>(0)).ToString(),
                rows.IsDBNull(1) ? null : new Lsn(rows.GetFieldValue<byte[]>(1)).ToString(),
                rows.GetDateTime(2), JsonSerializer.Deserialize<SchemaFinding[]>(rows.GetString(3)) ?? []));
        return result;
    }
}
