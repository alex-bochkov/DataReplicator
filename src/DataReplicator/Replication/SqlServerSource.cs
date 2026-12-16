using System.Data;
using Microsoft.Data.SqlClient;

namespace DataReplicator.Replication;

internal sealed partial class SqlServerSource(DatabaseConnections connections, string endpoint, ReplicationOptions settings)
{
    // Reserved solely for recognizing signatures from pre-upgrade catalogs.
    internal const string LegacyMarkerCapture = "dbo_DataReplicatorMarker";
    private readonly long windowBytes = settings.WindowMiB * 1024L * 1024;

    public async Task<SourceSchema> InspectAsync(CancellationToken token)
    {
        await using var connection = await OpenAsync(token);
        return await InspectAsync(connection, null, token);
    }

    public Task<CdcWindow> ReadWindowAsync(BoundPipeline pipeline, Position after, Lsn? limit, CancellationToken token)
        => ReadWindowAsync(new CapturePlan(pipeline.Definition, pipeline.SourceSignature,
            pipeline.Tables.Select(t => new CaptureTable(t.Index, t.Source, t.Columns.Select(c => c.Source).ToArray())).ToArray()),
            after, limit, token);

    public async Task<CdcWindow> ReadWindowAsync(CapturePlan pipeline, Position after, Lsn? limit, CancellationToken token)
    {
        await using var connection = await OpenAsync(token);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Snapshot, token);
        var schema = await InspectAsync(connection, transaction, token);
        if (Signature(schema, pipeline.Definition) != pipeline.SourceSignature)
        {
            throw new ReinitializationRequiredException("The source database lineage or capture schema changed.");
        }

        var (head, sourceNow) = await ReadHeadAsync(connection, transaction, token);
        if (head.Lsn < after.Lsn)
        {
            throw new ReinitializationRequiredException("The SQL Server capture head moved behind the saved checkpoint.");
        }

        var (minimums, retentionStart) = await RetentionAsync(connection, transaction, pipeline, after, token);
        var upper = limit is { } ceiling && ceiling < head.Lsn ? ceiling : head.Lsn;
        if (upper <= after.Lsn)
        {
            return new CdcWindow(head, sourceNow, after, [], minimums, new int[pipeline.Tables.Length], retentionStart);
        }

        var positions = await ReadPositionsAsync(connection, transaction, after.Lsn, upper, token);
        if (positions.Count == 0)
        {
            throw new ReinitializationRequiredException("SQL Server no longer exposes the CDC timeline for the requested interval.");
        }

        // Shrink the window at a commit boundary if the selected changes exceed the read-ahead budget.
        var count = positions.Count;
        while (true)
        {
            var through = positions[count - 1];
            await CheckDdlAsync(connection, transaction, pipeline, after.Lsn, through.Lsn, token);
            var (rows, firstOverflow) = await ReadRowsAsync(connection, transaction, pipeline, after.Lsn, positions[0].Lsn, through.Lsn, token);
            if (rows is not null)
            {
                var byCommit = rows.ToLookup(row => row.Commit);
                var selectedPositions = positions.Take(count).ToDictionary(position => position.Lsn);
                if (byCommit.Any(group => !selectedPositions.ContainsKey(group.Key)))
                {
                    throw new ReinitializationRequiredException("A captured transaction was missing from the CDC commit timeline.");
                }

                var transactions = new List<CdcTransaction>();
                var changeCounts = new int[pipeline.Tables.Length];
                foreach (var position in positions.Take(count))
                {
                    if (!byCommit.Contains(position.Lsn))
                    {
                        continue;
                    }

                    try
                    {
                        var captured = CdcOrdering.Assemble(position, byCommit[position.Lsn]);
                        transactions.Add(captured);
                        foreach (var change in captured.Changes)
                        {
                            changeCounts[change.TableIndex]++;
                        }
                    }
                    catch (CaptureOrderException exception)
                    {
                        throw new TransactionApplyException(position.Lsn, exception);
                    }
                }

                await transaction.CommitAsync(token);
                return new CdcWindow(head, sourceNow, through, transactions, minimums, changeCounts, retentionStart);
            }

            // If every observed row is in the first commit, shrinking and
            // sorting the same CDC range repeatedly would just hit it again.
            if (count == 1 || firstOverflow)
            {
                through = positions[0];
                // Re-read only the isolated commit under the original snapshot.
                // Each row image must still fit the configured memory budget.
                StagedChanges? staged = null;
                try
                {
                    using (var runs = new OrderedRuns(through, pipeline))
                    {
                        await ReadRowsAsync(connection, transaction, pipeline, after.Lsn, through.Lsn, through.Lsn, token, runs);
                        staged = runs.Complete(token);
                    }
                    await transaction.CommitAsync(token);
                    var result = new CdcWindow(head, sourceNow, through, [new CdcTransaction(through, staged)],
                        minimums, staged.TableCounts, retentionStart);
                    staged = null; // Ownership transfers to the returned window.
                    return result;
                }
                catch (Exception error) when (error is IOException or UnauthorizedAccessException)
                {
                    throw new TransactionApplyException(through.Lsn, new ReplicationException(
                        "Cannot stage this commit. Check free space and permissions on the service temp directory."));
                }
                catch (ReplicationException error) when (error is not ReinitializationRequiredException)
                {
                    throw new TransactionApplyException(through.Lsn, error);
                }
                finally { staged?.Dispose(); }
            }

            count = Math.Max(1, count / 2);
        }
    }

    // CDC is asynchronous. Sample a *lower* bound before the snapshot starts.
    // Neither the current CDC head nor a timestamp in another database identifies
    // the snapshot. Reconcile the overlap through a verified later source commit.
    public async Task<SourceFence> StartFenceAsync(BoundPipeline pipeline, CancellationToken token)
    {
        var connection = await OpenAsync(token);
        try
        {
            var (lower, _) = await ReadHeadAsync(connection, null, token);
            if (lower.Lsn.IsZero || lower.SourceTime is null)
                throw new ReplicationException("The source has no usable CDC high watermark. Check capture progress and retry.");

            var snapshot = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Snapshot, token);
            await using (var anchor = Command(connection, snapshot,
                $"SELECT TOP (1) 1 FROM {pipeline.Tables[0].Source.NameSql}"))
            {
                await anchor.ExecuteScalarAsync(token);
            }
            await using var clock = Command(connection, snapshot, "SELECT SYSDATETIMEOFFSET()");
            var anchored = (DateTimeOffset)(await clock.ExecuteScalarAsync(token))!;
            if (lower.SourceTime > anchored.DateTime.AddMilliseconds(4))
                throw new ReplicationException("The source clock is behind the CDC timeline. Retry after the clock stabilizes.");
            var schema = await InspectAsync(connection, snapshot, token);
            if (Signature(schema, pipeline.Definition) != pipeline.SourceSignature)
                throw new ReinitializationRequiredException("Source identity or CDC metadata changed before the snapshot.");
            return new SourceFence(connection, snapshot, lower, anchored);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    public async Task<Position> WaitForUpperAsync(SourceFence fence, CancellationToken token)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(settings.MarkerTimeoutSeconds));
        try
        {
            await using var connection = await OpenAsync(deadline.Token);
            while (true)
            {
                // The SQL Server time mapping includes idle scan entries. Require
                // progress past the anchor, including its entire datetime tick.
                await using var command = Command(connection, null, """
                    DECLARE @head binary(10) = sys.fn_cdc_get_max_lsn();
                    SELECT @head, sys.fn_cdc_map_lsn_to_time(@head), SYSDATETIMEOFFSET();
                    """);
                await using (var row = await command.ExecuteReaderAsync(deadline.Token))
                {
                    await row.ReadAsync(deadline.Token);
                    var head = row.IsDBNull(0) ? default : new Lsn(row.GetFieldValue<byte[]>(0));
                    var time = row.IsDBNull(1) ? (DateTime?)null : row.GetDateTime(1);
                    var now = row.GetFieldValue<DateTimeOffset>(2);
                    if (head < fence.Lower.Lsn || now.Offset != fence.AnchorTime.Offset || now < fence.AnchorTime
                        || time > now.DateTime.AddMilliseconds(4))
                        throw new ReplicationException("CDC or the SQL Server clock moved unexpectedly. Retry the snapshot.");
                    if (head > fence.Lower.Lsn && time > fence.AnchorTime.DateTime.AddMilliseconds(4))
                        return new Position(head, time);
                }
                await Task.Delay(350, deadline.Token);
            }
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            throw new ReplicationException("CDC did not progress beyond the read-only snapshot. Check capture health and the CDC wait timeout, then retry.");
        }
    }

    public SqlCommand SnapshotQuery(SourceFence fence, BoundTable table) =>
        Command(fence.Connection, fence.Transaction, $"SELECT {table.SourceColumns} FROM {table.Source.NameSql}");

    public static string Signature(SourceSchema schema, PipelineDefinition pipeline, bool legacy = false)
    {
        var selected = pipeline.Tables.Select(mapping => mapping.CaptureInstance).ToHashSet(StringComparer.Ordinal);
        // SQL Server CDC may convert char/varchar through the database code
        // page before writing the change table. A corrupt key or value cannot
        // be recovered by decoding the resulting bytes differently.
        foreach (var mapping in pipeline.Tables)
        {
            var table = schema.Tables.FirstOrDefault(t => t.CaptureInstance == mapping.CaptureInstance);
            var unsafeColumn = table?.Columns.FirstOrDefault(c => c.IncompatibleCodePage
                && mapping.Columns.Any(m => m.Source == c.Name));
            if (unsafeColumn is not null)
                throw new DataIntegrityException($"CDC cannot guarantee the text in {mapping.CaptureInstance}.{unsafeColumn.Name}. "
                    + "The char or varchar code page differs from the database. Verify the source and capture collations before replication.");
        }
        if (legacy) selected.Add(LegacyMarkerCapture);
        return BoundPipeline.Fingerprint(new
        {
            schema.DatabaseId,
            schema.RecoveryFork,
            schema.SnapshotEnabled,
            Tables = schema.Tables.Where(table => selected.Contains(table.CaptureInstance)).ToArray()
        });
    }

    private async Task<SqlConnection> OpenAsync(CancellationToken token)
    {
        var connection = connections.Source(endpoint);
        try
        {
            await connection.OpenAsync(token);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private async Task<SourceSchema> InspectAsync(SqlConnection connection, SqlTransaction? transaction, CancellationToken token)
    {
        await using var command = Command(connection, transaction, """
            -- Physical database GUIDs can differ across synchronized replicas.
            -- Only the AG database identity can follow a planned role change.
            SELECT ds.is_cdc_enabled, ds.snapshot_isolation_state,
                   COALESCE(ds.group_database_id, rs.database_guid), rs.recovery_fork_guid,
                   CASE WHEN ds.group_database_id IS NULL OR DATABASEPROPERTYEX(DB_NAME(), 'Updateability') = N'READ_WRITE'
                        THEN 1 ELSE 0 END
            FROM sys.databases AS ds
            LEFT JOIN sys.database_recovery_status AS rs ON rs.database_id = ds.database_id
            WHERE ds.database_id = DB_ID();

            IF EXISTS (SELECT 1 FROM sys.databases WHERE database_id = DB_ID() AND is_cdc_enabled = 1)
            BEGIN
                SELECT ct.capture_instance, sc.name, t.name, t.object_id, ct.object_id,
                    CONVERT(bit, CASE WHEN COLUMNPROPERTY(ct.object_id, N'__$command_id', 'ColumnId') IS NOT NULL THEN 1 ELSE 0 END),
                    (SELECT COUNT(*) FROM sys.indexes AS pk
                     JOIN sys.index_columns AS pkc ON pkc.object_id = pk.object_id AND pkc.index_id = pk.index_id
                     WHERE pk.object_id = t.object_id AND pk.is_primary_key = 1 AND pkc.key_ordinal > 0)
                FROM cdc.change_tables AS ct
                JOIN sys.tables AS t ON t.object_id = ct.source_object_id
                JOIN sys.schemas AS sc ON sc.schema_id = t.schema_id
                ORDER BY ct.capture_instance;

                SELECT ct.object_id, cc.column_name, st.name, col.max_length, col.precision, col.scale,
                    col.is_computed, col.is_nullable, CONVERT(int, COALESCE(pkc.key_ordinal, 0)),
                    cc.column_ordinal, col.collation_name, cdt.name, cdcol.max_length, cdcol.precision, cdcol.scale,
                    CONVERT(bit, CASE WHEN st.name IN (N'varchar',N'char') AND (
                        COLLATIONPROPERTY(col.collation_name, 'CodePage') <>
                            COLLATIONPROPERTY(CONVERT(sysname,DATABASEPROPERTYEX(DB_NAME(),'Collation')), 'CodePage')
                        OR COLLATIONPROPERTY(col.collation_name, 'CodePage') <> COLLATIONPROPERTY(cdcol.collation_name, 'CodePage')
                    ) THEN 1 ELSE 0 END)
                FROM cdc.change_tables AS ct
                JOIN cdc.captured_columns AS cc ON cc.object_id = ct.object_id
                JOIN sys.columns AS col ON col.object_id = ct.source_object_id
                    AND col.column_id = cc.column_id AND col.name = cc.column_name
                LEFT JOIN sys.types AS st ON st.user_type_id = col.system_type_id
                LEFT JOIN sys.columns AS cdcol ON cdcol.object_id = ct.object_id AND cdcol.name = cc.column_name
                LEFT JOIN sys.types AS cdt ON cdt.user_type_id = cdcol.system_type_id
                LEFT JOIN sys.indexes AS pk ON pk.object_id = col.object_id AND pk.is_primary_key = 1
                LEFT JOIN sys.index_columns AS pkc ON pkc.object_id = pk.object_id AND pkc.index_id = pk.index_id
                    AND pkc.column_id = col.column_id
                ORDER BY ct.object_id, cc.column_ordinal;
            END
            """);
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token) || !reader.GetBoolean(0))
        {
            throw new ReplicationException("This source must already have SQL Server CDC enabled.");
        }

        if (reader.IsDBNull(2) || reader.IsDBNull(3))
        {
            throw new ReplicationException("The SQL Server login must be able to read the source database GUID and recovery fork.");
        }

        if (reader.GetInt32(4) != 1)
            throw new ReplicationException("The availability group database is not writable. Connect to the current primary.");

        var snapshot = reader.GetByte(1) == 1;
        var databaseId = reader.GetGuid(2);
        var recoveryFork = reader.GetGuid(3);
        await reader.NextResultAsync(token);
        var tables = new List<SourceTable>();
        while (await reader.ReadAsync(token))
        {
            tables.Add(new SourceTable(reader.GetString(0), reader.GetString(1), reader.GetString(2),
                reader.GetInt32(3), reader.GetInt32(4), reader.GetBoolean(5), reader.GetInt32(6), []));
        }

        await reader.NextResultAsync(token);
        var columns = new Dictionary<int, List<SourceColumn>>();
        while (await reader.ReadAsync(token))
        {
            var id = reader.GetInt32(0);
            if (!columns.TryGetValue(id, out var tableColumns))
            {
                tableColumns = [];
                columns.Add(id, tableColumns);
            }

            tableColumns.Add(new SourceColumn(reader.GetString(1), reader.IsDBNull(2) ? "unsupported" : reader.GetString(2),
                reader.GetInt16(3), reader.GetByte(4), reader.GetByte(5), reader.GetBoolean(6), reader.GetBoolean(7),
                reader.GetInt32(8), reader.GetInt32(9), reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetString(11), reader.IsDBNull(12) ? null : reader.GetInt16(12),
                reader.IsDBNull(13) ? null : reader.GetByte(13), reader.IsDBNull(14) ? null : reader.GetByte(14))
                { IncompatibleCodePage = reader.GetBoolean(15) });
        }

        return new SourceSchema(databaseId, recoveryFork, snapshot, tables
            .OrderBy(table => table.CaptureInstance, StringComparer.Ordinal)
            .Select(table => table with { Columns = columns.GetValueOrDefault(table.ChangeId)?.ToArray() ?? [] }).ToArray());
    }

    private async Task<(Position Head, DateTime SourceNow)> ReadHeadAsync(
        SqlConnection connection, SqlTransaction? transaction, CancellationToken token)
    {
        await using var command = Command(connection, transaction, """
            DECLARE @head binary(10) = sys.fn_cdc_get_max_lsn();
            SELECT @head, sys.fn_cdc_map_lsn_to_time(@head), SYSDATETIME();
            """);
        await using var row = await command.ExecuteReaderAsync(token);
        await row.ReadAsync(token);
        var lsn = row.IsDBNull(0) ? default : new Lsn(row.GetFieldValue<byte[]>(0));
        return (new Position(lsn, row.IsDBNull(1) ? null : row.GetDateTime(1)), row.GetDateTime(2));
    }

    private async Task<(Dictionary<string, Lsn>, DateTime?)> RetentionAsync(
        SqlConnection connection, SqlTransaction transaction, CapturePlan pipeline, Position after, CancellationToken token,
        ICollection<string>? reviewGaps = null)
    {
        await using var command = Command(connection, transaction, """
            SELECT ct.capture_instance, sys.fn_cdc_get_min_lsn(ct.capture_instance),
                   sys.fn_cdc_increment_lsn(@checkpoint),
                   sys.fn_cdc_map_lsn_to_time(sys.fn_cdc_get_min_lsn(ct.capture_instance))
            FROM cdc.change_tables AS ct
            """);
        command.Parameters.Add("@checkpoint", SqlDbType.Binary, 10).Value = after.Lsn.ToArray();
        await using var reader = await command.ExecuteReaderAsync(token);
        var selected = pipeline.Tables.Select(table => table.Source.CaptureInstance).ToHashSet(StringComparer.Ordinal);
        var minimums = new Dictionary<string, Lsn>(StringComparer.Ordinal);
        DateTime? latestStart = null;
        var hasAllTimes = true;
        while (await reader.ReadAsync(token))
        {
            var capture = reader.GetString(0);
            if (!selected.Contains(capture))
            {
                continue;
            }

            var minimum = reader.IsDBNull(1) ? default : new Lsn(reader.GetFieldValue<byte[]>(1));
            if (minimum.IsZero || reader.IsDBNull(2))
            {
                throw new ReinitializationRequiredException($"The CDC low watermark is unavailable for {capture}. Check capture permissions.");
            }

            if (new Lsn(reader.GetFieldValue<byte[]>(2)) < minimum)
            {
                var reason = $"CDC retention advanced past the checkpoint for {capture}. Oldest retained LSN is {minimum}.";
                if (reviewGaps is null) throw new ReinitializationRequiredException(reason);
                reviewGaps.Add(reason);
            }

            if (reader.IsDBNull(3)) hasAllTimes = false;
            else if (latestStart is null || latestStart < reader.GetDateTime(3)) latestStart = reader.GetDateTime(3);
            minimums.Add(capture, minimum);
        }

        if (minimums.Count != selected.Count)
        {
            throw new ReinitializationRequiredException("A configured capture instance is missing.");
        }

        return (minimums, hasAllTimes ? latestStart : null);
    }

    private async Task<List<Position>> ReadPositionsAsync(
        SqlConnection connection, SqlTransaction transaction, Lsn after, Lsn upper, CancellationToken token)
    {
        await using var command = Command(connection, transaction, """
            SELECT TOP (@count) start_lsn, tran_end_time
            FROM cdc.lsn_time_mapping
            WHERE start_lsn > @after AND start_lsn <= @upper
            ORDER BY start_lsn
            """);
        command.Parameters.Add("@count", SqlDbType.Int).Value = settings.WindowTransactions;
        AddRange(command, after, upper);
        await using var reader = await command.ExecuteReaderAsync(token);
        var positions = new List<Position>();
        while (await reader.ReadAsync(token))
        {
            positions.Add(new Position(new Lsn(reader.GetFieldValue<byte[]>(0)), reader.GetDateTime(1)));
        }

        return positions;
    }

    private async Task CheckDdlAsync(SqlConnection connection, SqlTransaction transaction, CapturePlan pipeline,
        Lsn after, Lsn upper, CancellationToken token)
    {
        var ids = pipeline.Tables.Select(table => table.Source.ChangeId);
        await using var command = Command(connection, transaction, $"""
            SELECT TOP (1) ct.capture_instance
            FROM cdc.ddl_history AS ddl
            JOIN cdc.change_tables AS ct ON ct.object_id = ddl.object_id
            WHERE ddl.object_id IN ({string.Join(", ", ids)}) AND ddl.ddl_lsn > @after AND ddl.ddl_lsn <= @upper
            """);
        AddRange(command, after, upper);
        if (await command.ExecuteScalarAsync(token) is string capture)
        {
            throw new ReinitializationRequiredException($"CDC recorded source DDL for {capture} after the checkpoint.");
        }
    }

    private async Task<(List<CdcRow>? Rows, bool FirstOverflow)> ReadRowsAsync(SqlConnection connection, SqlTransaction transaction, CapturePlan pipeline,
        Lsn after, Lsn first, Lsn upper, CancellationToken token, OrderedRuns? runs = null)
    {
        static ReplicationException RowTooLarge() => new(
            "A single CDC row image exceeds the memory window. Increase the CDC window size and retry.");
        var rows = new List<CdcRow>();
        var onlyFirst = true;
        long bytes = 0;
        foreach (var table in pipeline.Tables)
        {
            var remaining = settings.WindowRows - rows.Count;
            // Measure MAX columns before fetching the projected row so a single LOB cannot overrun the window budget.
            var lobBytes = table.Columns.Where(column => column.Length == -1)
                .Select(column => $"COALESCE(DATALENGTH({Identifiers.Sql(column.Name)}), CONVERT(bigint, 0))").ToArray();
            var byteExpression = lobBytes.Length == 0 ? "CONVERT(bigint, 0)" : string.Join(" + ", lobBytes);
            await using var command = Command(connection, transaction, $"""
                SELECT TOP (@rows) [__$start_lsn], [__$command_id], [__$seqval], [__$operation],
                    {byteExpression}, {table.SourceColumns}
                FROM {table.Source.ChangeSql}
                WHERE [__$start_lsn] > @after AND [__$start_lsn] <= @upper
                ORDER BY [__$start_lsn], [__$command_id], [__$seqval], [__$operation]
                """);
            command.Parameters.Add("@rows", SqlDbType.Int).Value = runs is null ? remaining + 1 : int.MaxValue;
            AddRange(command, after, upper);
            await using var reader = await command.ExecuteReaderAsync(CommandBehavior.SequentialAccess, token);
            while (await reader.ReadAsync(token))
            {
                var lsn = new Lsn(reader.GetFieldValue<byte[]>(0));
                onlyFirst &= lsn == first;
                if (runs is not null) bytes = 0;
                if (rows.Count == settings.WindowRows)
                {
                    return (null, onlyFirst);
                }

                if (reader.IsDBNull(1))
                {
                    throw new TransactionApplyException(lsn, new CaptureOrderException("A captured row has no CDC command ID."));
                }

                var commandId = reader.GetInt32(1);
                var sequence = new Lsn(reader.GetFieldValue<byte[]>(2));
                var operation = (ChangeOperation)reader.GetInt32(3);
                var lobSize = reader.GetInt64(4);
                if (lobSize > windowBytes - bytes)
                {
                    if (runs is not null) throw RowTooLarge();
                    return (null, onlyFirst);
                }

                var values = new object?[table.Columns.Length];
                bytes += 64 + values.Length * 8L;
                for (var index = 0; index < values.Length; index++)
                {
                    try
                    {
                        values[index] = ColumnTypes.Normalize(table.Columns[index], reader.GetValue(index + 5));
                    }
                    catch (ReplicationException exception)
                    {
                        throw new TransactionApplyException(lsn, exception);
                    }

                    bytes += values[index] switch
                    {
                        string value => value.Length * 2L,
                        byte[] value => value.Length,
                        _ => 32
                    };
                    if (bytes > windowBytes)
                    {
                        if (runs is not null) throw RowTooLarge();
                        return (null, onlyFirst);
                    }
                }

                var row = new CdcRow(lsn, table.Index, commandId, sequence, operation, values);
                if (runs is null) rows.Add(row);
                else runs.Add(row);
            }
        }

        return (rows, false);
    }

    private SqlCommand Command(SqlConnection connection, SqlTransaction? transaction, string sql) =>
        new(sql, connection, transaction) { CommandTimeout = settings.CommandTimeoutSeconds };

    private static void AddRange(SqlCommand command, Lsn after, Lsn upper)
    {
        command.Parameters.Add("@after", SqlDbType.Binary, 10).Value = after.ToArray();
        command.Parameters.Add("@upper", SqlDbType.Binary, 10).Value = upper.ToArray();
    }

    internal sealed class SourceFence(
        SqlConnection connection, SqlTransaction transaction, Position lower, DateTimeOffset anchorTime) : IAsyncDisposable
    {
        public SqlConnection Connection { get; } = connection;
        public SqlTransaction Transaction { get; } = transaction;
        public Position Lower { get; } = lower;
        public DateTimeOffset AnchorTime { get; } = anchorTime;

        public async ValueTask DisposeAsync()
        {
            try { await Transaction.DisposeAsync(); }
            finally { await Connection.DisposeAsync(); }
        }
    }
}

// The capture worker needs only the SQL Server projection, even after a cold
// restart with every target offline. Target identifiers never enter CDC queries.
internal sealed record CaptureTable(int Index, SourceTable Source, SourceColumn[] Columns)
{
    public string SourceColumns => string.Join(", ", Columns.Select(c => Identifiers.Sql(c.Name)));
}

internal sealed record CapturePlan(PipelineDefinition Definition, string SourceSignature, CaptureTable[] Tables)
{
    public static CapturePlan Create(PipelineDefinition definition, SourceSchema schema)
    {
        var tables = definition.Tables.Select((mapping, index) =>
        {
            var table = schema.Tables.Single(t => t.CaptureInstance == mapping.CaptureInstance);
            var columns = mapping.Columns.Select(c => table.Columns.Single(source => source.Name == c.Source)).ToArray();
            return new CaptureTable(index, table, columns);
        }).ToArray();
        return new CapturePlan(definition, SqlServerSource.Signature(schema, definition), tables);
    }
}
