using System.Buffers.Binary;
using System.Data;
using Microsoft.Data.SqlClient;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Replication;

internal sealed class PostgresTarget(NpgsqlConnection connection, Guid pipelineId)
{
    internal NpgsqlConnection Connection => connection;
    public const string MetadataSchema = "data_replicator";
    private const int WriteBatchSize = 256;
    private const long CatalogLock = 4452968787691197274;

    public async Task<bool> TryLockAsync(CancellationToken token)
    {
        await using var command = Command("SELECT pg_catalog.pg_try_advisory_lock(@key)");
        command.Parameters.AddWithValue("key", BinaryPrimitives.ReadInt64BigEndian(pipelineId.ToByteArray()));
        return await command.ExecuteScalarAsync(token) is true;
    }

    public async Task UnlockAsync()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        try
        {
            await using var command = Command("SELECT pg_catalog.pg_advisory_unlock(@key)");
            command.Parameters.AddWithValue("key", BinaryPrimitives.ReadInt64BigEndian(pipelineId.ToByteArray()));
            await command.ExecuteScalarAsync(deadline.Token);
        }
        catch (Exception exception) when (exception is NpgsqlException or InvalidOperationException or OperationCanceledException)
        {
            // Closing a broken connection or resetting the pooled session also releases its lock.
        }
    }

    public async Task EnsureStateAsync(CancellationToken token)
    {
        await using var probe = Command("""
            SELECT to_regclass('data_replicator.pipeline_state') IS NOT NULL
               AND to_regclass('data_replicator.table_ownership') IS NOT NULL
            """);
        if (await probe.ExecuteScalarAsync(token) is not true)
        {
            await using var transaction = await connection.BeginTransactionAsync(token);
            await using var create = Command("""
                SELECT pg_catalog.pg_advisory_xact_lock(@key);
                CREATE SCHEMA IF NOT EXISTS data_replicator;
                CREATE TABLE IF NOT EXISTS data_replicator.pipeline_state (
                    pipeline_id uuid PRIMARY KEY,
                    applied_lsn bytea CHECK (octet_length(applied_lsn) = 10),
                    source_commit_time timestamp,
                    binding_signature text,
                    paused boolean NOT NULL DEFAULT false,
                    reinitialize_reason text,
                    applied_at timestamptz,
                    last_error text,
                    failed_lsn bytea CHECK (octet_length(failed_lsn) = 10),
                    validated_at timestamptz,
                    validation jsonb NOT NULL DEFAULT '[]'
                );
                CREATE TABLE IF NOT EXISTS data_replicator.table_ownership (
                    target_schema text NOT NULL,
                    target_table text NOT NULL,
                    pipeline_id uuid NOT NULL REFERENCES data_replicator.pipeline_state (pipeline_id),
                    PRIMARY KEY (target_schema, target_table)
                );
                """, transaction);
            create.Parameters.AddWithValue("key", CatalogLock);
            await create.ExecuteNonQueryAsync(token);
            await transaction.CommitAsync(token);
        }

        await using var row = StateCommand("""
            INSERT INTO data_replicator.pipeline_state (pipeline_id)
            VALUES (@id) ON CONFLICT (pipeline_id) DO NOTHING
            """);
        await row.ExecuteNonQueryAsync(token);
    }

    public async Task<PipelineState> ReadStateAsync(NpgsqlTransaction? transaction, bool forUpdate, CancellationToken token)
    {
        await using var command = StateCommand("""
            SELECT applied_lsn, source_commit_time, binding_signature, paused, reinitialize_reason,
                   applied_at, last_error, failed_lsn, validated_at, validation::text
            FROM data_replicator.pipeline_state WHERE pipeline_id = @id
            """ + (forUpdate ? " FOR UPDATE" : ""), transaction);
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token))
        {
            throw new ReplicationException("The destination no longer contains the pipeline state row.");
        }

        var checkpoint = reader.IsDBNull(0) ? null : new Position(new Lsn(reader.GetFieldValue<byte[]>(0)),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1));
        return new PipelineState(checkpoint, reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetBoolean(3),
            reader.IsDBNull(4) ? null : reader.GetString(4), reader.IsDBNull(5) ? null : reader.GetDateTime(5),
            reader.IsDBNull(6) ? null : reader.GetString(6), reader.IsDBNull(7) ? null : new Lsn(reader.GetFieldValue<byte[]>(7)),
            reader.IsDBNull(8) ? null : reader.GetDateTime(8),
            System.Text.Json.JsonSerializer.Deserialize<TableValidation[]>(reader.GetString(9)) ?? []);
    }

    public async Task SetPausedAsync(bool paused, CancellationToken token)
    {
        await using var command = StateCommand("UPDATE data_replicator.pipeline_state SET paused = @paused WHERE pipeline_id = @id");
        command.Parameters.AddWithValue("paused", paused);
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task SaveFailureAsync(Exception error, bool reinitialize, CancellationToken token)
    {
        await using var command = StateCommand("""
            UPDATE data_replicator.pipeline_state
            SET last_error = @error, failed_lsn = @lsn,
                reinitialize_reason = CASE WHEN @reinitialize THEN @error ELSE reinitialize_reason END
            WHERE pipeline_id = @id
            """);
        command.Parameters.AddWithValue("error", ReplicationErrors.Describe(error));
        command.Parameters.AddWithValue("lsn", NpgsqlDbType.Bytea,
            error is TransactionApplyException apply ? apply.Lsn.ToArray() : DBNull.Value);
        command.Parameters.AddWithValue("reinitialize", reinitialize);
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task ClearFailureAsync(CancellationToken token)
    {
        await using var command = StateCommand("""
            UPDATE data_replicator.pipeline_state SET last_error=NULL, failed_lsn=NULL
            WHERE pipeline_id=@id AND reinitialize_reason IS NULL
            """);
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task SaveValidationAsync(
        NpgsqlTransaction transaction, IReadOnlyList<TableValidation> validation, CancellationToken token)
    {
        await using var command = StateCommand("""
            UPDATE data_replicator.pipeline_state SET validated_at = clock_timestamp(), validation = @results
            WHERE pipeline_id = @id
            """, transaction);
        command.Parameters.AddWithValue("results", NpgsqlDbType.Jsonb, System.Text.Json.JsonSerializer.Serialize(validation));
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task EnsureTableAsync(TableMapping mapping, SourceColumn[] sources, int[] keyIndexes,
        NpgsqlTransaction transaction, CancellationToken token)
    {
        // CREATE TABLE IF NOT EXISTS still requires CREATE on the schema.
        // Leave pre-provisioned relations to the normal compatibility checks.
        await using var probe = Command("""
            SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = @schema AND c.relname = @table
            )
            """, transaction);
        probe.Parameters.AddWithValue("schema", mapping.TargetSchema);
        probe.Parameters.AddWithValue("table", mapping.TargetTable);
        if (await probe.ExecuteScalarAsync(token) is true) return;

        var name = Identifiers.Pg(mapping.TargetSchema, mapping.TargetTable);
        var columns = sources.Select((source, i) =>
            $"{Identifiers.Pg(mapping.Columns[i].Target)} {ColumnTypes.TargetTypeSql(source)}{(source.Nullable ? "" : " NOT NULL")}");
        var keys = keyIndexes.Select(i => Identifiers.Pg(mapping.Columns[i].Target));
        await using var create = Command($"""
            CREATE TABLE {name} ({string.Join(", ", columns)}, PRIMARY KEY ({string.Join(", ", keys)}))
            """, transaction);
        try
        {
            await create.ExecuteNonQueryAsync(token);
        }
        catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.InvalidSchemaName)
        {
            throw new ReplicationException($"Create the PostgreSQL schema {mapping.TargetSchema} before mapping {mapping.TargetName}.");
        }
        catch (PostgresException error) when (error.SqlState == PostgresErrorCodes.InsufficientPrivilege)
        {
            throw new ReplicationException($"Cannot create {mapping.TargetName}. Grant the destination role USAGE and CREATE on schema {mapping.TargetSchema} or provide a compatible table.");
        }
    }

    private const string InspectTable = """
            SELECT relation.oid, CASE
                    WHEN relation.relpersistence = 'p' AND NOT relation.relispartition
                         AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits
                             WHERE inhrelid = relation.oid OR inhparent = relation.oid)
                    THEN relation.relkind::text ELSE 'unsupported' END,
                EXISTS (
                    SELECT 1 FROM pg_catalog.pg_trigger AS trigger_def
                    WHERE trigger_def.tgrelid = relation.oid AND NOT trigger_def.tgisinternal AND trigger_def.tgenabled <> 'D'
                ),
                relation.relhasrules, relation.relrowsecurity,
                ARRAY(
                    SELECT key_col.attname::text
                    FROM pg_catalog.pg_index AS index_def
                    CROSS JOIN LATERAL unnest(index_def.indkey) WITH ORDINALITY AS key_def(attnum, ord)
                    JOIN pg_catalog.pg_attribute AS key_col ON key_col.attrelid = relation.oid
                        AND key_col.attnum = key_def.attnum
                    WHERE index_def.indrelid = relation.oid AND index_def.indisprimary
                        AND key_def.ord <= index_def.indnkeyatts
                    ORDER BY key_def.ord
                ),
                attr.attname::text,
                CASE WHEN type_def.typnamespace = 'pg_catalog'::regnamespace
                    AND COALESCE(coll.collisdeterministic, true) THEN type_def.typname::text ELSE 'unsupported' END,
                attr.atttypmod, attr.attnotnull, attr.attgenerated <> '',
                (attr.atthasdef OR attr.attidentity <> ''), attr.attidentity::text, coll.oid::text
            FROM pg_catalog.pg_class AS relation
            JOIN pg_catalog.pg_namespace AS schema_def ON schema_def.oid = relation.relnamespace
            JOIN pg_catalog.pg_attribute AS attr ON attr.attrelid = relation.oid
            JOIN pg_catalog.pg_type AS type_def ON type_def.oid = attr.atttypid
            LEFT JOIN pg_catalog.pg_collation AS coll ON coll.oid = attr.attcollation
            WHERE schema_def.nspname = @schema AND relation.relname = @table
                AND attr.attnum > 0 AND NOT attr.attisdropped
            ORDER BY attr.attnum
            """;

    public async Task<TargetTable> InspectAsync(TableMapping mapping, NpgsqlTransaction? transaction, CancellationToken token)
    {
        await using var command = Command(InspectTable, transaction);
        command.Parameters.AddWithValue("schema", mapping.TargetSchema);
        command.Parameters.AddWithValue("table", mapping.TargetTable);
        await using var reader = await command.ExecuteReaderAsync(token);
        return await ReadShapeAsync(reader, mapping, token);
    }

    private static async Task<TargetTable> ReadShapeAsync(NpgsqlDataReader reader, TableMapping mapping, CancellationToken token)
    {
        if (!await reader.ReadAsync(token))
        {
            throw new ReinitializationRequiredException(
                $"Destination {mapping.TargetName} is missing or has no columns. Check the mapping and start a new snapshot to rebuild a missing table.");
        }

        var shape = new TargetTable(reader.GetFieldValue<uint>(0), reader.GetString(1), reader.GetBoolean(2),
            reader.GetBoolean(3), reader.GetBoolean(4), reader.GetFieldValue<string[]>(5), []);
        var columns = new List<TargetColumn>();
        do
        {
            columns.Add(new TargetColumn(reader.GetString(6), reader.GetString(7), reader.GetInt32(8),
                reader.GetBoolean(9), reader.GetBoolean(10), reader.GetBoolean(11), reader.GetString(12),
                reader.IsDBNull(13) ? null : reader.GetString(13)));
        } while (await reader.ReadAsync(token));

        return shape with { Columns = columns.ToArray() };
    }

    public async Task<TargetForeignKey[]> ReadForeignKeysAsync(
        BoundTable[] tables, NpgsqlTransaction? transaction, CancellationToken token)
    {
        await using var command = Command("""
            SELECT conrelid, confrelid, condeferrable, confdeltype::text, confupdtype::text,
                   pg_catalog.pg_get_constraintdef(oid)
            FROM pg_catalog.pg_constraint
            WHERE contype = 'f' AND (conrelid = ANY(@oids) OR confrelid = ANY(@oids))
            ORDER BY conrelid, confrelid, conname
            """, transaction);
        command.Parameters.AddWithValue("oids", NpgsqlDbType.Array | NpgsqlDbType.Oid,
            tables.Select(table => table.Target.Oid).ToArray());
        await using var reader = await command.ExecuteReaderAsync(token);
        var constraints = new List<TargetForeignKey>();
        while (await reader.ReadAsync(token))
        {
            constraints.Add(new TargetForeignKey(reader.GetFieldValue<uint>(0), reader.GetFieldValue<uint>(1),
                reader.GetBoolean(2), reader.GetString(3), reader.GetString(4), reader.GetString(5)));
        }

        return constraints.ToArray();
    }

    private static readonly string[] WriteSettings =
        ["SET LOCAL synchronous_commit = on", "SET LOCAL lock_timeout = '5s'", "SET CONSTRAINTS ALL DEFERRED"];

    public async Task<NpgsqlTransaction> BeginWriteAsync(CancellationToken token)
    {
        var transaction = await connection.BeginTransactionAsync(token);
        try
        {
            await using var command = Command(string.Join("; ", WriteSettings), transaction);
            await command.ExecuteNonQueryAsync(token);
            return transaction;
        }
        catch
        {
            await transaction.DisposeAsync();
            throw;
        }
    }

    public async Task CreateStageAsync(BoundTable table, NpgsqlTransaction transaction, CancellationToken token)
    {
        await using var command = Command($"""
            CREATE TEMP TABLE {Identifiers.Pg(table.StageName)} ON COMMIT DROP AS
                SELECT {table.TargetColumns} FROM {table.LiveSql} WITH NO DATA
            """, transaction);
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task<long> CopyAsync(
        SqlCommand select, BoundTable table, Action<long> report, CancellationToken token)
    {
        await using var reader = await select.ExecuteReaderAsync(CommandBehavior.SequentialAccess, token);
        await using var importer = await connection.BeginBinaryImportAsync(
            $"COPY {table.StageSql} ({table.TargetColumns}) FROM STDIN (FORMAT BINARY)", token);
        long count = 0;
        while (await reader.ReadAsync(token))
        {
            await importer.StartRowAsync(token);
            for (var index = 0; index < table.Columns.Length; index++)
            {
                var column = table.Columns[index];
                var value = ColumnTypes.Normalize(column, reader.GetValue(index));
                if (value is null)
                {
                    await importer.WriteNullAsync(token);
                }
                else
                {
                    await importer.WriteAsync(value, column.Type, token);
                }
            }

            count++;
            if (count % 1000 == 0)
            {
                report(count);
            }
        }

        if (await importer.CompleteAsync(token) != (ulong)count)
        {
            throw new DataIntegrityException($"PostgreSQL copied an unexpected row count for {table.Mapping.TargetName}.");
        }

        report(count);
        return count;
    }

    public async Task KeyStageAsync(BoundTable table, NpgsqlTransaction transaction, CancellationToken token)
    {
        await using var command = Command($"ALTER TABLE {table.StageSql} ADD PRIMARY KEY ({table.KeyColumns})", transaction);
        await command.ExecuteNonQueryAsync(token);
    }

    // A row-count limit alone can materialize an entire staged LOB transaction.
    // Flush at 1 MiB of estimated image data, allowing one larger mutation.
    private static IEnumerable<Change[]> Batches(IReadOnlyList<Change> changes)
    {
        if (changes is not StagedChanges) return changes.Chunk(WriteBatchSize);
        return Bounded();

        IEnumerable<Change[]> Bounded()
        {
            static long Size(object?[]? values) => values?.Sum(value => value switch
            {
                string text => text.Length * 2L + 32,
                byte[] bytes => bytes.Length + 32L,
                _ => 40L
            }) ?? 0;

            var chunk = new List<Change>(WriteBatchSize);
            long size = 0;
            foreach (var change in changes)
            {
                size += Size(change.Values) + Size(change.Before);
                chunk.Add(change);
                if (size < StagedChanges.ChunkBytes && chunk.Count < WriteBatchSize) continue;
                yield return chunk.ToArray();
                chunk.Clear();
                size = 0;
            }
            if (chunk.Count != 0) yield return chunk.ToArray();
        }
    }

    // The source snapshot may already include some of the captured changes.
    // Replace by key in private staging only. The strict live path below must
    // still reject a missing row or a conflicting insert.
    public async Task ReconcileStageAsync(BoundPipeline pipeline, CdcTransaction changes, long[] counts,
        NpgsqlTransaction transaction, CancellationToken token)
    {
        var deltas = new long[pipeline.Tables.Length];
        try
        {
            foreach (var chunk in Batches(changes.Changes))
            {
                await using var batch = new NpgsqlBatch(connection, transaction);
                var operations = new List<(int Table, bool Insert)>(chunk.Length * 2);
                foreach (var change in chunk)
                {
                    var table = pipeline.Tables[change.TableIndex];
                    if (change.Operation is not (ChangeOperation.Insert or ChangeOperation.Delete or ChangeOperation.AfterUpdate)
                        || (change.Operation == ChangeOperation.AfterUpdate) != (change.Before is not null)
                        || change.Values.Length != table.Columns.Length
                        || change.Before is not null && change.Before.Length != table.Columns.Length)
                    {
                        throw new DataIntegrityException($"Incomplete CDC images for {table.Mapping.TargetName}.");
                    }

                    void Remove(object?[] key)
                    {
                        var delete = new Change(table.Index, ChangeOperation.Delete, key, null);
                        batch.BatchCommands.Add(WriteCommand(table, delete, staging: true));
                        operations.Add((table.Index, false));
                    }

                    // On a primary-key change the snapshot can contain the old
                    // row, the new one, both (after key reuse), or neither.
                    if (change.Before is { } before && table.KeyIndexes.Any(i => !Equals(before[i], change.Values[i])))
                        Remove(before);
                    Remove(change.Values);
                    if (change.Operation != ChangeOperation.Delete)
                    {
                        var insert = new Change(table.Index, ChangeOperation.Insert, change.Values, null);
                        batch.BatchCommands.Add(WriteCommand(table, insert, staging: true));
                        operations.Add((table.Index, true));
                    }
                }

                await batch.ExecuteNonQueryAsync(token);
                for (var i = 0; i < operations.Count; i++)
                {
                    var (index, insert) = operations[i];
                    var affected = batch.BatchCommands[i].RecordsAffected;
                    if (insert ? affected != 1 : affected is not (0 or 1))
                        throw new DataIntegrityException($"Unexpected staging row count for {pipeline.Tables[index].Mapping.TargetName}.");
                    deltas[index] += insert ? affected : -affected;
                }
            }

            for (var i = 0; i < deltas.Length; i++)
                counts[i] += deltas[i];
        }
        catch (Exception exception) when (exception is ReplicationException or NpgsqlException or TimeoutException)
        {
            throw new TransactionApplyException(changes.Position.Lsn, exception);
        }
    }

    public async Task ApplyAsync(BoundPipeline pipeline, CdcTransaction changes, NpgsqlTransaction transaction,
        bool staging, CancellationToken token, NpgsqlBatchCommand? checkpoint = null)
    {
        try
        {
            var remaining = changes.Changes.Count;
            foreach (var chunk in Batches(changes.Changes))
            {
                await using var batch = new NpgsqlBatch(connection, transaction);
                foreach (var change in chunk)
                {
                    batch.BatchCommands.Add(WriteCommand(pipeline.Tables[change.TableIndex], change, staging));
                }

                remaining -= chunk.Length;
                if (remaining == 0 && checkpoint is not null)
                    batch.BatchCommands.Add(checkpoint);
                await batch.ExecuteNonQueryAsync(token);
                for (var index = 0; index < chunk.Length; index++)
                {
                    if (batch.BatchCommands[index].RecordsAffected != 1)
                    {
                        var table = pipeline.Tables[chunk[index].TableIndex].Mapping.TargetName;
                        throw new DataIntegrityException($"The CDC mutation affected an unexpected number of rows in {table}.");
                    }
                }
                if (remaining == 0 && checkpoint is not null && checkpoint.RecordsAffected != 1)
                    throw new DataIntegrityException("The destination checkpoint was not updated.");
            }
            if (remaining != 0)
                throw new DataIntegrityException("The transaction length changed during replay.");
        }
        catch (Exception exception) when (exception is ReplicationException or NpgsqlException or TimeoutException)
        {
            throw new TransactionApplyException(changes.Position.Lsn, exception);
        }
    }

    public async Task AdvanceAsync(Position expected, Position through, string signature, BoundPipeline pipeline,
        CdcTransaction? changes, CancellationToken token)
    {
        if (through.Lsn <= expected.Lsn || changes is not null && changes.Position != through)
        {
            throw new DataIntegrityException("A CDC checkpoint advance must match the next processed commit boundary.");
        }

        await using var transaction = await connection.BeginTransactionAsync(token);
        int[] affected = changes?.Changes switch
        {
            null => [],
            StagedChanges staged => Enumerable.Range(0, staged.TableCounts.Length)
                .Where(i => staged.TableCounts[i] > 0).ToArray(),
            var rows => rows.Select(change => change.TableIndex).Distinct().Order().ToArray()
        };
        await RequireReadyAsync(transaction, expected, signature, pipeline, affected, token);

        // The last DML batch also writes the checkpoint. Keep COMMIT separate so
        // row counts and the staged reader's final integrity check can veto it.
        if (changes is { Changes.Count: > 0 })
            await ApplyAsync(pipeline, changes, transaction, staging: false, token,
                CheckpointCommand(through, signature, initialized: false));
        else
            await SaveCheckpointAsync(transaction, through, signature, initialized: false, token);

        try
        {
            await transaction.CommitAsync(token);
        }
        catch (Exception exception) when (changes is not null && (exception is NpgsqlException or TimeoutException))
        {
            // The server may have committed even if the client did not receive its reply. The next poll reads state again.
            throw new TransactionApplyException(through.Lsn, exception);
        }
    }

    public async Task LockForPublishAsync(BoundPipeline pipeline, NpgsqlTransaction transaction, CancellationToken token)
    {
        foreach (var table in pipeline.Tables.OrderBy(table => table.LiveSql, StringComparer.Ordinal))
        {
            await using var own = StateCommand("""
                INSERT INTO data_replicator.table_ownership (target_schema, target_table, pipeline_id)
                VALUES (@schema, @table, @id) ON CONFLICT (target_schema, target_table) DO NOTHING;
                SELECT pipeline_id FROM data_replicator.table_ownership
                WHERE target_schema = @schema AND target_table = @table;
                """, transaction);
            own.Parameters.AddWithValue("schema", table.Mapping.TargetSchema);
            own.Parameters.AddWithValue("table", table.Mapping.TargetTable);
            await using var reader = await own.ExecuteReaderAsync(token);
            if (!await reader.ReadAsync(token) || reader.GetGuid(0) != pipelineId)
            {
                throw new ReplicationException($"Another pipeline owns {table.Mapping.TargetName}.");
            }
        }

        var names = string.Join(", ", pipeline.Tables.Select(table => table.LiveSql).Order(StringComparer.Ordinal));
        await using var command = Command($"LOCK TABLE {names} IN SHARE ROW EXCLUSIVE MODE", transaction);
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task PublishAsync(BoundPipeline pipeline, PipelineState expected, Position checkpoint,
        long[] expectedCounts, NpgsqlTransaction transaction, CancellationToken token)
    {
        var state = await ReadStateAsync(transaction, forUpdate: true, token);
        if (state.Checkpoint != expected.Checkpoint || state.Signature != expected.Signature)
        {
            throw new ReplicationException("The checkpoint changed while the snapshot was being prepared.");
        }

        foreach (var table in pipeline.InsertOrder.Reverse())
        {
            await using var delete = Command($"DELETE FROM {table.LiveSql}", transaction);
            await delete.ExecuteNonQueryAsync(token);
        }

        foreach (var table in pipeline.InsertOrder)
        {
            await using var insert = Command($"""
                INSERT INTO {table.LiveSql} ({table.TargetColumns})
                OVERRIDING SYSTEM VALUE
                SELECT {table.TargetColumns} FROM {table.StageSql}
                """, transaction);
            await insert.ExecuteNonQueryAsync(token);
        }

        foreach (var table in pipeline.Tables)
        {
            if (await CountAsync(table.LiveSql, transaction, token) != expectedCounts[table.Index])
            {
                throw new DataIntegrityException($"The published row count for {table.Mapping.TargetName} did not match staging.");
            }
        }

        await SaveCheckpointAsync(transaction, checkpoint, pipeline.Signature, initialized: true, token);
    }

    public async Task<long> CountAsync(string relationSql, NpgsqlTransaction transaction, CancellationToken token)
    {
        await using var command = Command($"SELECT COUNT(*) FROM {relationSql}", transaction);
        return (long)(await command.ExecuteScalarAsync(token))!;
    }

    public async Task<TableValidation> ValidateAsync(BoundTable table, NpgsqlTransaction transaction, CancellationToken token)
    {
        var source = $"SELECT {table.TargetColumns} FROM {table.StageSql}";
        var target = $"SELECT {table.TargetColumns} FROM {table.LiveSql}";
        await using var command = Command($"""
            SELECT (SELECT COUNT(*) FROM {table.StageSql}), (SELECT COUNT(*) FROM {table.LiveSql}),
                   (SELECT COUNT(*) FROM ({source} EXCEPT ALL {target}) AS missing),
                   (SELECT COUNT(*) FROM ({target} EXCEPT ALL {source}) AS extra)
            """, transaction);
        await using var reader = await command.ExecuteReaderAsync(token);
        await reader.ReadAsync(token);
        return new TableValidation(table.Mapping.TargetName, reader.GetInt64(0), reader.GetInt64(1),
            reader.GetInt64(2), reader.GetInt64(3));
    }

    public async Task<NpgsqlTransaction> BeginValidationAsync(CancellationToken token) =>
        await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, token);

    internal static NpgsqlBatchCommand WriteCommand(BoundTable table, Change change, bool staging)
    {
        var name = staging ? table.StageSql : table.LiveSql;
        var command = new NpgsqlBatchCommand();

        if (change.Operation == ChangeOperation.Insert)
        {
            var placeholders = string.Join(", ", table.Columns.Select((_, index) => $"${index + 1}"));
            command.CommandText = $"INSERT INTO {name} ({table.TargetColumns}) OVERRIDING SYSTEM VALUE VALUES ({placeholders})";
            AddValues(command, table.Columns, change.Values);
            return command;
        }

        var keys = change.Before ?? change.Values;
        var update = change.Operation == ChangeOperation.AfterUpdate;
        var offset = update ? table.Columns.Length : 0;
        var where = string.Join(" AND ", table.KeyIndexes.Select((index, ordinal) =>
            $"{Identifiers.Pg(table.Columns[index].Target.Name)} = ${offset + ordinal + 1}"));
        if (update)
        {
            var assignments = string.Join(", ", table.Columns.Select((column, index) =>
                $"{Identifiers.Pg(column.Target.Name)} = ${index + 1}"));
            command.CommandText = $"UPDATE {name} SET {assignments} WHERE {where}";
            AddValues(command, table.Columns, change.Values);
        }
        else
        {
            command.CommandText = $"DELETE FROM {name} WHERE {where}";
        }

        foreach (var index in table.KeyIndexes)
        {
            AddValue(command, table.Columns[index], keys[index]
                ?? throw new DataIntegrityException($"CDC omitted a non-null key value for {table.Mapping.TargetName}."));
        }

        return command;
    }

    private async Task SaveCheckpointAsync(NpgsqlTransaction transaction, Position position, string signature,
        bool initialized, CancellationToken token)
    {
        await using var batch = new NpgsqlBatch(connection, transaction);
        batch.BatchCommands.Add(CheckpointCommand(position, signature, initialized));
        if (await batch.ExecuteNonQueryAsync(token) != 1)
            throw new DataIntegrityException("The destination checkpoint was not updated.");
    }

    private NpgsqlBatchCommand CheckpointCommand(Position position, string signature, bool initialized)
    {
        var command = new NpgsqlBatchCommand("""
            UPDATE data_replicator.pipeline_state
            SET applied_lsn = @lsn, source_commit_time = @source_time, binding_signature = @signature,
                applied_at = clock_timestamp(), last_error = NULL, failed_lsn = NULL,
                reinitialize_reason = NULL, paused = CASE WHEN @initialized THEN false ELSE paused END,
                validated_at = CASE WHEN @initialized THEN NULL ELSE validated_at END,
                validation = CASE WHEN @initialized THEN '[]'::jsonb ELSE validation END
            WHERE pipeline_id = @id
            """);
        command.Parameters.AddWithValue("id", pipelineId);
        command.Parameters.AddWithValue("lsn", position.Lsn.ToArray());
        command.Parameters.AddWithValue("source_time", NpgsqlDbType.Timestamp, (object?)position.SourceTime ?? DBNull.Value);
        command.Parameters.AddWithValue("signature", signature);
        command.Parameters.AddWithValue("initialized", initialized);
        return command;
    }

    // Inspect the checkpoint and affected tables in one round trip, in lock order.
    // This batch performs no mutations even if the guard returns no row.
    private async Task RequireReadyAsync(NpgsqlTransaction tx, Position expected, string signature,
        BoundPipeline pipeline, int[] affected, CancellationToken token)
    {
        await using var batch = new NpgsqlBatch(connection, tx);
        foreach (var setting in WriteSettings)
            batch.BatchCommands.Add(new NpgsqlBatchCommand(setting));

        var check = new NpgsqlBatchCommand("""
            SELECT 1 FROM data_replicator.pipeline_state
            WHERE pipeline_id=@id AND applied_lsn=@lsn AND source_commit_time IS NOT DISTINCT FROM @time
              AND binding_signature=@signature AND NOT paused AND reinitialize_reason IS NULL
            FOR UPDATE
            """);
        check.Parameters.AddWithValue("id", pipelineId);
        check.Parameters.AddWithValue("lsn", expected.Lsn.ToArray());
        check.Parameters.AddWithValue("time", NpgsqlDbType.Timestamp, (object?)expected.SourceTime ?? DBNull.Value);
        check.Parameters.AddWithValue("signature", signature);
        batch.BatchCommands.Add(check);
        if (affected.Length > 0)
        {
            var names = string.Join(", ", affected.Select(index => pipeline.Tables[index].LiveSql));
            batch.BatchCommands.Add(new NpgsqlBatchCommand($"LOCK TABLE {names} IN ROW EXCLUSIVE MODE"));
            foreach (var index in affected)
            {
                var mapping = pipeline.Tables[index].Mapping;
                var inspect = new NpgsqlBatchCommand(InspectTable);
                inspect.Parameters.AddWithValue("schema", mapping.TargetSchema);
                inspect.Parameters.AddWithValue("table", mapping.TargetTable);
                batch.BatchCommands.Add(inspect);
            }
        }

        await using var reader = await batch.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token) || reader.GetInt32(0) != 1)
            throw new ReplicationException("The destination checkpoint or pipeline state changed. Reloading the saved checkpoint.");
        foreach (var index in affected)
        {
            var table = pipeline.Tables[index];
            if (!await reader.NextResultAsync(token))
                throw new DataIntegrityException("Incomplete target metadata during replay.");
            var current = await ReadShapeAsync(reader, table.Mapping, token);
            var bound = table.Target;
            // Record equality compares arrays by identity. Check both arrays by
            // value, then compare all remaining fields without serializing them.
            if (!current.Key.AsSpan().SequenceEqual(bound.Key)
                || !current.Columns.AsSpan().SequenceEqual(bound.Columns)
                || (current with { Key = bound.Key, Columns = bound.Columns }) != bound)
                throw new ReinitializationRequiredException($"The destination schema for {table.Mapping.TargetName} changed.");
        }
    }

    private static void AddValues(NpgsqlBatchCommand command, BoundColumn[] columns, object?[] values)
    {
        for (var index = 0; index < columns.Length; index++)
        {
            AddValue(command, columns[index], values[index]);
        }
    }

    private static void AddValue(NpgsqlBatchCommand command, BoundColumn column, object? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = column.Type, Value = value ?? DBNull.Value });

    private NpgsqlCommand Command(string sql, NpgsqlTransaction? transaction = null) => new(sql, connection, transaction);

    private NpgsqlCommand StateCommand(string sql, NpgsqlTransaction? transaction = null)
    {
        var command = Command(sql, transaction);
        command.Parameters.AddWithValue("id", pipelineId);
        return command;
    }
}
