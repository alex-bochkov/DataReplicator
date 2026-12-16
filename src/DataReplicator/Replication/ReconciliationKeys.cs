using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Replication;

// Walk each native primary key index independently. SQL Server and PostgreSQL
// disagree about text collations, UUID order and some composite-key orderings.
// A shared "last key" or matching two sorted pages would silently skip rows.
internal sealed class ReconciliationKeys(BoundTable table, int rows, int timeout, long rowBudget)
{
    private readonly BoundColumn[] keys = table.KeyIndexes.Select(i => table.Columns[i]).ToArray();
    // The lookup sends the union as one typed parameter set to SQL Server.
    // Keep it below the 2,100 parameter ceiling even for composite keys.
    private readonly int batchSize = 1000 / table.KeyIndexes.Length;

    private static Type KeyType(BoundColumn column) => column.Type switch
    {
        NpgsqlDbType.Smallint => typeof(short),
        NpgsqlDbType.Integer => typeof(int),
        NpgsqlDbType.Bigint => typeof(long),
        NpgsqlDbType.Boolean => typeof(bool),
        NpgsqlDbType.Numeric => typeof(decimal),
        NpgsqlDbType.Date => typeof(DateOnly),
        NpgsqlDbType.Time => typeof(TimeOnly),
        NpgsqlDbType.Timestamp or NpgsqlDbType.TimestampTz => typeof(DateTime),
        NpgsqlDbType.Uuid => typeof(Guid),
        NpgsqlDbType.Bytea => typeof(byte[]),
        NpgsqlDbType.Text or NpgsqlDbType.Varchar => typeof(string),
        _ => throw new ReplicationException("Unsupported reconciliation key type.")
    };

    private object[] Decode(byte[] cursor)
    {
        using var json = JsonDocument.Parse(cursor);
        return keys.Select((key, i) => json.RootElement[i].Deserialize(KeyType(key))!).ToArray();
    }

    private static byte[] EndOfPage(List<object[]> page, int size)
    {
        if (page.Count <= size) return [];
        page.RemoveAt(size);
        return JsonSerializer.SerializeToUtf8Bytes(page[^1]);
    }

    private static bool CanLookUp(SourceColumn source, object value)
    {
        // An out-of-domain destination key cannot have a source match.
        // Avoid passing it to SqlClient, which could throw or round it.
        if (value is decimal number)
        {
            if (decimal.Round(number, source.Scale) != number) return false;
            if (source.Type == "money") return number is >= -922337203685477.5808m and <= 922337203685477.5807m;
            if (source.Type == "smallmoney") return number is >= -214748.3648m and <= 214748.3647m;
            decimal limit = 1;
            for (var i = 0; i < source.Precision - source.Scale; i++) limit *= 10;
            return number > -limit && number < limit;
        }
        return source.Type switch
        {
            "tinyint" => (short)value is >= 0 and <= 255,
            "datetime" => (DateTime)value >= System.Data.SqlTypes.SqlDateTime.MinValue.Value
                && (DateTime)value <= System.Data.SqlTypes.SqlDateTime.MaxValue.Value,
            "smalldatetime" => (DateTime)value >= new DateTime(1900, 1, 1)
                && (DateTime)value <= new DateTime(2079, 6, 6, 23, 59, 0),
            _ => true
        };
    }

    private static string AddKey(SqlCommand command, string name, BoundColumn column, object value)
    {
        var source = column.Source;
        if (source.Type is "varchar" or "char" or "nvarchar" or "nchar" && source.Collation is { } collation)
        {
            // An ANSI SqlParameter would encode with the database default
            // code page, which can differ from the indexed column.
            command.Parameters.Add(name, SqlDbType.NVarChar).Value = value;
            // COLLATE requires a literal name, not a bracketed identifier.
            if (collation.Length is < 1 or > 128 || collation.Any(c => !char.IsAsciiLetterOrDigit(c) && c != '_'))
                throw new ReplicationException("Unsupported SQL Server key collation.");
            var text = $"{name} COLLATE {collation}";
            return source.Type is "varchar" or "char"
                ? $"CONVERT({source.Type}({source.Length}), {text})" : text;
        }
        var type = source.Type switch
        {
            "numeric" => SqlDbType.Decimal,
            "timestamp" => SqlDbType.Binary,
            _ => Enum.Parse<SqlDbType>(source.Type, ignoreCase: true)
        };
        var parameter = command.Parameters.Add(name, type);
        if (type == SqlDbType.Decimal) parameter.Precision = source.Precision;
        if (type is SqlDbType.Decimal or SqlDbType.Time or SqlDbType.DateTime2 or SqlDbType.DateTimeOffset)
            parameter.Scale = source.Scale;
        parameter.Value = value switch
        {
            DateOnly date => date.ToDateTime(TimeOnly.MinValue),
            TimeOnly time => time.ToTimeSpan(),
            DateTime instant when type == SqlDbType.DateTimeOffset => new DateTimeOffset(instant, TimeSpan.Zero),
            _ => value
        };
        return name;
    }

    private async Task<(List<object[]> Rows, byte[] Next)> SourceAsync(
        SqlServerSource.SourceFence fence, byte[]? cursor, int size, CancellationToken token)
    {
        List<object[]> page = [];
        if (cursor is { Length: 0 }) return (page, []);
        var names = keys.Select(k => Identifiers.Sql(k.Source.Name)).ToArray();
        await using var command = new SqlCommand { Connection = fence.Connection, Transaction = fence.Transaction,
            CommandTimeout = timeout };
        var filter = "";
        if (cursor is not null)
        {
            var last = Decode(cursor);
            var clauses = new List<string>();
            var prefix = "";
            for (var i = 0; i < keys.Length; i++)
            {
                var key = AddKey(command, $"@k{i}", keys[i], last[i]);
                clauses.Add($"({prefix}{names[i]} < {key})");
                prefix += $"{names[i]} = {key} AND ";
            }
            filter = "WHERE " + string.Join(" OR ", clauses);
        }
        command.CommandText = $"""
            SELECT TOP ({size + 1}) {string.Join(", ", names)} FROM {table.Source.NameSql}
            {filter} ORDER BY {string.Join(", ", names.Select(n => n + " DESC"))}
            """;
        await using var reader = await command.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
            page.Add(keys.Select((key, i) => ColumnTypes.Normalize(key, reader.GetValue(i))!).ToArray());
        return (page, EndOfPage(page, size));
    }

    private async Task<(List<object[]> Rows, byte[] Next)> TargetAsync(
        NpgsqlConnection db, NpgsqlTransaction tx, byte[]? cursor, int size, CancellationToken token)
    {
        List<object[]> page = [];
        if (cursor is { Length: 0 }) return (page, []);
        await using var command = new NpgsqlCommand { Connection = db, Transaction = tx };
        var filter = "";
        if (cursor is not null)
        {
            var last = Decode(cursor);
            for (var i = 0; i < keys.Length; i++)
                command.Parameters.AddWithValue(keys[i].Type, last[i]);
            var parameters = string.Join(", ", table.Target.Key.Select(name =>
                "$" + (Array.FindIndex(keys, k => k.Target.Name == name) + 1)));
            var names = string.Join(", ", table.Target.Key.Select(Identifiers.Pg));
            filter = $"WHERE ({names}) < ({parameters})";
        }
        var order = string.Join(", ", table.Target.Key.Select(k => Identifiers.Pg(k) + " DESC"));
        command.CommandText = $"""
            SELECT {table.KeyColumns} FROM {table.LiveSql}
            {filter} ORDER BY {order} LIMIT {size + 1}
            """;
        await using var reader = await command.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
            page.Add(keys.Select((key, i) => key.Type switch
            {
                NpgsqlDbType.Date => (object)reader.GetFieldValue<DateOnly>(i),
                NpgsqlDbType.Time => reader.GetFieldValue<TimeOnly>(i),
                _ => reader.GetValue(i)
            }).ToArray());
        return (page, EndOfPage(page, size));
    }

    public async Task<(byte[] Source, byte[] Target)> StageAsync(SqlServerSource.SourceFence fence,
        PostgresTarget target, NpgsqlTransaction tx, PageCursor cursor, CancellationToken token)
    {
        await target.CreateStageAsync(table, tx, token);
        await using var selected = new NpgsqlCommand($"""
            CREATE TEMP TABLE dr_compared ON COMMIT DROP AS
                SELECT {table.KeyColumns} FROM {table.LiveSql} WITH NO DATA;
            ALTER TABLE pg_temp.dr_compared ADD PRIMARY KEY ({table.KeyColumns});
            CREATE TEMP TABLE dr_expected ON COMMIT DROP AS
                SELECT {table.TargetColumns} FROM {table.LiveSql} WITH NO DATA;
            ALTER TABLE pg_temp.dr_expected ADD PRIMARY KEY ({table.KeyColumns});
            """, target.Connection, tx);
        await selected.ExecuteNonQueryAsync(token);

        var sourceCursor = cursor.Source;
        var targetCursor = cursor.Target;
        // The two index walks can return the same key in different batches.
        // Keep the union in typed PostgreSQL temp tables, never in a growing
        // client-side list. All lookups read the same SQL Server snapshot.
        for (var leftToRead = rows; leftToRead > 0; leftToRead -= batchSize)
        {
            var size = Math.Min(batchSize, leftToRead);
            var left = await SourceAsync(fence, sourceCursor, size, token);
            var right = await TargetAsync(target.Connection, tx, targetCursor, size, token);
            await LookupAsync(fence, target, tx, left.Rows.Concat(right.Rows), token);
            sourceCursor = left.Next;
            targetCursor = right.Next;
            if (sourceCursor.Length == 0 && targetCursor.Length == 0) break;
        }
        await using var finish = new NpgsqlCommand($"""
            DROP TABLE {table.StageSql};
            ALTER TABLE pg_temp.dr_expected RENAME TO {Identifiers.Pg(table.StageName)};
            ANALYZE pg_temp.dr_compared;
            """, target.Connection, tx);
        await finish.ExecuteNonQueryAsync(token);
        return (sourceCursor!, targetCursor!);
    }

    private async Task LookupAsync(SqlServerSource.SourceFence fence, PostgresTarget target,
        NpgsqlTransaction tx, IEnumerable<object[]> selected, CancellationToken token)
    {
        await using var lookup = new SqlCommand { Connection = fence.Connection, Transaction = fence.Transaction,
            CommandTimeout = timeout };
        var values = new List<string>();
        await using var batch = new NpgsqlBatch(target.Connection, tx);
        var insert = $"INSERT INTO pg_temp.dr_compared VALUES ({string.Join(",", keys.Select((_, i) => $"${i+1}"))}) ON CONFLICT DO NOTHING";
        foreach (var row in selected)
        {
            var add = new NpgsqlBatchCommand(insert);
            for (var i = 0; i < keys.Length; i++) add.Parameters.AddWithValue(keys[i].Type, row[i]);
            batch.BatchCommands.Add(add);
            // Even an unrepresentable target key stays in dr_compared.
            if (keys.Where((k, i) => !CanLookUp(k.Source, row[i])).Any()) continue;
            var parameters = keys.Select((key, i) => AddKey(lookup, $"@r{values.Count}c{i}", key, row[i]));
            values.Add($"({string.Join(",", parameters)})");
        }
        if (batch.BatchCommands.Count > 0) await batch.ExecuteNonQueryAsync(token);
        if (values.Count > 0)
        {
            // EXISTS returns each snapshot row at most once even if both
            // pages contain it or several keys match under source collation.
            var names = string.Join(",", keys.Select((_, i) => "k" + i));
            var match = string.Join(" AND ", keys.Select((k, i) => $"s.{Identifiers.Sql(k.Source.Name)}=p.k{i}"));
            var query = $"""
                FROM {table.Source.NameSql} AS s
                WHERE EXISTS (SELECT 1 FROM (VALUES {string.Join(",", values)}) AS p({names}) WHERE {match})
                """;
            var blobs = table.Columns.Where(c => c.Source.Length == -1).Select(c =>
                $"COALESCE(DATALENGTH(s.{Identifiers.Sql(c.Source.Name)}),0)").ToArray();
            if (blobs.Length > 0)
            {
                lookup.CommandText = $"SELECT TOP (1) 1 {query} AND ({string.Join(" + ", blobs)}) > {rowBudget}";
                if (await lookup.ExecuteScalarAsync(token) is not null)
                    throw new ReplicationException("A reconciliation row exceeds the CDC memory budget. The cursor was preserved.");
            }
            lookup.CommandText = $"SELECT {table.SourceColumns} {query}";
            await target.CopyAsync(lookup, table, _ => { }, token);
            await using var merge = new NpgsqlCommand($"""
                INSERT INTO pg_temp.dr_expected ({table.TargetColumns})
                    SELECT {table.TargetColumns} FROM {table.StageSql} ON CONFLICT DO NOTHING;
                TRUNCATE TABLE {table.StageSql};
                """, target.Connection, tx);
            await merge.ExecuteNonQueryAsync(token);
        }
    }
}
