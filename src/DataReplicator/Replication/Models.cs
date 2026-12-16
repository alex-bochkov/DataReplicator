using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.SqlClient;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Replication;

public class ReplicationException(string message) : Exception(message);
internal sealed class ReinitializationRequiredException(string message) : ReplicationException(message);
internal class DataIntegrityException(string message) : ReplicationException(message);
internal sealed class CaptureOrderException(string message) : DataIntegrityException(message);
internal sealed class TransactionApplyException(Lsn lsn, Exception cause) : Exception("CDC transaction failed.", cause)
{
    public Lsn Lsn { get; } = lsn;
}

internal static class ReplicationErrors
{
    public static string Describe(Exception exception) => exception switch
    {
        TransactionApplyException apply => Describe(apply.InnerException!),
        ReplicationException safe => safe.Message,
        SqlException sql => $"SQL Server returned error {sql.Number}.",
        PostgresException postgres => $"PostgreSQL returned SQLSTATE {postgres.SqlState}.",
        NpgsqlException => "The PostgreSQL connection or command failed.",
        TimeoutException => "The operation timed out.",
        _ => "The operation failed. Check the service log for the exception type."
    };
}

internal static class Identifiers
{
    public static bool ValidSqlServer(string value) => !string.IsNullOrWhiteSpace(value)
        && value.Length <= 128 && !value.Contains('\0');

    public static bool ValidPostgres(string value) => !string.IsNullOrWhiteSpace(value)
        && Encoding.UTF8.GetByteCount(value) <= 63 && !value.Contains('\0');

    public static string Sql(string value) => "[" + value.Replace("]", "]]", StringComparison.Ordinal) + "]";
    public static string Pg(string value) => "\"" + value.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    public static string Sql(string schema, string table) => $"{Sql(schema)}.{Sql(table)}";
    public static string Pg(string schema, string table) => $"{Pg(schema)}.{Pg(table)}";
}

internal readonly record struct Lsn : IComparable<Lsn>
{
    private readonly ulong high;
    private readonly ushort low;

    public Lsn(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length != 10)
        {
            throw new ArgumentException("A SQL Server LSN contains 10 bytes.", nameof(bytes));
        }

        high = BinaryPrimitives.ReadUInt64BigEndian(bytes);
        low = BinaryPrimitives.ReadUInt16BigEndian(bytes[8..]);
    }

    public bool IsZero => high == 0 && low == 0;

    public byte[] ToArray()
    {
        var bytes = new byte[10];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, high);
        BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(8), low);
        return bytes;
    }

    public int CompareTo(Lsn other)
    {
        var comparison = high.CompareTo(other.high);
        return comparison == 0 ? low.CompareTo(other.low) : comparison;
    }

    public static bool operator <(Lsn left, Lsn right) => left.CompareTo(right) < 0;
    public static bool operator >(Lsn left, Lsn right) => left.CompareTo(right) > 0;
    public static bool operator <=(Lsn left, Lsn right) => left.CompareTo(right) <= 0;
    public static bool operator >=(Lsn left, Lsn right) => left.CompareTo(right) >= 0;
    public override string ToString() => $"0x{high:X16}{low:X4}";
}

public sealed record SourceColumn(
    string Name, string Type, short Length, byte Precision, byte Scale,
    bool Computed, bool Nullable, int KeyOrder, int Ordinal, string? Collation,
    string? ChangeType, short? ChangeLength, byte? ChangePrecision, byte? ChangeScale)
{
    // A live capability check, excluded from the stored schema fingerprint.
    internal bool IncompatibleCodePage { get; init; }
}

public sealed record SourceTable(
    string CaptureInstance, string Schema, string Name, int SourceId, int ChangeId,
    bool CommandIdAvailable, int KeyColumns, SourceColumn[] Columns)
{
    public string DisplayName => $"{Schema}.{Name}";
    internal string NameSql => Identifiers.Sql(Schema, Name);
    internal string ChangeSql => Identifiers.Sql("cdc", CaptureInstance + "_CT");
}

internal sealed record SourceSchema(Guid DatabaseId, Guid RecoveryFork, bool SnapshotEnabled, SourceTable[] Tables);

internal sealed record TargetColumn(
    string Name, string Type, int TypeModifier, bool NotNull, bool Generated, bool HasDefault,
    string Identity, string? Collation);

internal sealed record TargetTable(
    uint Oid, string Kind, bool HasTriggers, bool HasRules, bool RowSecurity,
    string[] Key, TargetColumn[] Columns);

internal sealed record TargetForeignKey(
    uint Child, uint Parent, bool Deferrable, string DeleteAction, string UpdateAction, string Definition);

internal record CodecColumn(SourceColumn Source, NpgsqlDbType Type);
internal sealed record BoundColumn(SourceColumn Source, TargetColumn Target, NpgsqlDbType Type)
    : CodecColumn(Source, Type);

internal sealed record BoundTable(
    int Index, SourceTable Source, TableMapping Mapping, TargetTable Target, BoundColumn[] Columns, int[] KeyIndexes)
{
    public string LiveSql => Identifiers.Pg(Mapping.TargetSchema, Mapping.TargetTable);
    public string StageName => $"dr_stage_{Index}";
    public string StageSql => Identifiers.Pg("pg_temp", StageName);
    public string SourceColumns => string.Join(", ", Columns.Select(column => Identifiers.Sql(column.Source.Name)));
    public string TargetColumns => string.Join(", ", Columns.Select(column => Identifiers.Pg(column.Target.Name)));
    public string KeyColumns => string.Join(", ", KeyIndexes.Select(index => Identifiers.Pg(Columns[index].Target.Name)));
}

internal sealed record BoundPipeline(
    PipelineDefinition Definition, BoundTable[] Tables,
    BoundTable[] InsertOrder, string SourceSignature, string Signature, string? LegacySignature = null)
{
    public BoundPipeline RequireSignature(string? expected)
    {
        if (Signature == expected) return this;
        if (expected is not null && LegacySignature == expected) return this with { Signature = expected };
        throw new ReinitializationRequiredException("The source, capture instance, mappings, or destination schema changed.");
    }

    public static string Fingerprint<T>(T value)
        => Convert.ToHexString(SHA256.HashData(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(value)));
}

internal enum ChangeOperation { Delete = 1, Insert = 2, BeforeUpdate = 3, AfterUpdate = 4 }

internal sealed record CdcRow(Lsn Commit, int TableIndex, int Command, Lsn Sequence, ChangeOperation Operation, object?[] Values);
internal sealed record Change(int TableIndex, ChangeOperation Operation, object?[] Values, object?[]? Before);
internal sealed record Position(Lsn Lsn, DateTime? SourceTime);
internal sealed record CdcTransaction(Position Position, IReadOnlyList<Change> Changes) : IDisposable
{
    public void Dispose() => (Changes as StagedChanges)?.Dispose();
}

internal sealed record CdcWindow(
    Position Head, DateTime SourceNow, Position Through, IReadOnlyList<CdcTransaction> Transactions,
    IReadOnlyDictionary<string, Lsn> Min, int[] ChangeCounts, DateTime? RetentionStart = null) : IDisposable
{
    public void Dispose()
    {
        foreach (var transaction in Transactions) transaction.Dispose();
    }
}

internal sealed record PipelineState(
    Position? Checkpoint, string? Signature, bool Paused, string? ReinitializeReason,
    DateTime? AppliedAt, string? LastError, Lsn? FailedLsn, DateTime? ValidatedAt,
    IReadOnlyList<TableValidation> Validation);

public sealed record TableValidation(string Table, long SourceRows, long TargetRows, long MissingRows, long ExtraRows)
{
    public bool Matches => MissingRows == 0 && ExtraRows == 0 && SourceRows == TargetRows;
}
