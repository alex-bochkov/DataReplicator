using System.Text;
using NpgsqlTypes;

namespace DataReplicator.Replication;

// Version 1: little-endian primitives, a raw 10-byte SQL Server LSN, and tagged
// values in mapping order. No local time conversion, provider-specific type IDs
// or JSON numbers. The enclosing stream pins the ordered source projection.
internal static class TransactionCodec
{
    private const uint Version = 0x01545244; // DRT, version 1
    private const int MaxChanges = 1_000_000;
    internal static readonly UTF8Encoding Utf8 = new(false, throwOnInvalidBytes: true);

    private enum Tag : byte
    {
        Null = 0, Boolean = 1, Int16 = 2, Int32 = 3, Int64 = 4, Single = 5, Double = 6,
        Decimal = 7, String = 8, Binary = 9, Guid = 10, Date = 11, Time = 12,
        Timestamp = 13, UtcTimestamp = 14
    }

    public static byte[] Encode(CdcTransaction transaction)
    {
        if (transaction.Changes is StagedChanges || transaction.Changes.Count > MaxChanges) throw Invalid();
        using var buffer = new MemoryStream();
        using var writer = new BinaryWriter(buffer, Utf8, leaveOpen: true);
        WriteHeader(writer, transaction.Position, transaction.Changes.Count);
        foreach (var change in transaction.Changes) WriteChange(writer, change);
        return buffer.ToArray();
    }

    internal static void WriteHeader(BinaryWriter writer, Position position, int count)
    {
        if (position.Lsn.IsZero || position.SourceTime?.Kind == DateTimeKind.Local || count < 0)
            throw Invalid();
        writer.Write(Version);
        writer.Write(position.Lsn.ToArray());
        writer.Write(position.SourceTime?.ToBinary() ?? -1L);
        writer.Write(count); // Zero represents a capture watermark.
    }

    internal static void WriteChange(BinaryWriter writer, Change change)
    {
        if (change.TableIndex < 0 || !IsOperation(change.Operation)
            || (change.Operation == ChangeOperation.AfterUpdate) != (change.Before is not null)
            || change.Before is not null && change.Before.Length != change.Values.Length)
        {
            throw Invalid();
        }

        writer.Write(change.TableIndex);
        writer.Write((byte)change.Operation);
        WriteValues(writer, change.Values);
        if (change.Before is not null)
        {
            WriteValues(writer, change.Before);
        }
    }

    public static CdcTransaction Decode(byte[] payload, BoundPipeline bound, Lsn expectedLsn)
    {
        using var input = new MemoryStream(payload, writable: false);
        using var reader = new BinaryReader(input, Utf8);
        var (position, count) = ReadHeader(reader, expectedLsn, MaxChanges);
        var changes = new Change[count];
        for (var index = 0; index < count; index++) changes[index] = ReadChange(reader, bound, null);
        if (input.Position != input.Length) throw Invalid();
        return new CdcTransaction(position, changes);
    }

    internal static (Position Position, int Count) ReadHeader(BinaryReader reader, Lsn expectedLsn, int maximum)
    {
        try
        {
            if (reader.ReadUInt32() != Version || expectedLsn.IsZero || new Lsn(reader.ReadBytes(10)) != expectedLsn)
                throw Invalid();
            var time = reader.ReadInt64();
            // SQL Server tran_end_time is a wall clock. Reject local DateTime encodings.
            DateTime? sourceTime = time == -1 ? null : time >= 0 ? DateTime.FromBinary(time) : throw Invalid();
            var count = reader.ReadInt32();
            var input = reader.BaseStream;
            if (count < 0 || count > maximum || count > (input.Length - input.Position) / 10)
                throw Invalid();
            return (new Position(expectedLsn, sourceTime), count);
        }
        catch (Exception error) when (error is IOException or ArgumentException or FormatException or OverflowException)
        {
            throw Invalid();
        }
    }

    internal static Change ReadChange(BinaryReader reader, BoundPipeline? bound, CodecColumn[][]? projection)
    {
        try
        {
            var table = reader.ReadInt32();
            var operation = (ChangeOperation)reader.ReadByte();
            if ((uint)table >= (uint)(bound?.Tables.Length ?? projection!.Length) || !IsOperation(operation))
                throw Invalid();

            var columns = bound?.Tables[table].Columns ?? projection![table];
            var values = ReadValues(reader, columns, before: false);
            var before = operation == ChangeOperation.AfterUpdate
                ? ReadValues(reader, columns, before: true) : null;
            return new Change(table, operation, values, before);
        }
        catch (Exception error) when (error is IOException or ArgumentException or FormatException or OverflowException)
        {
            throw Invalid();
        }
    }

    private static bool IsOperation(ChangeOperation operation) =>
        operation is ChangeOperation.Insert or ChangeOperation.Delete or ChangeOperation.AfterUpdate;

    private static void WriteValues(BinaryWriter writer, object?[] values)
    {
        if (values.Length is < 1 or > 512)
        {
            throw Invalid();
        }

        writer.Write(values.Length);
        foreach (var value in values)
        {
            switch (value)
            {
                case null: writer.Write((byte)Tag.Null); break;
                case bool b: writer.Write((byte)Tag.Boolean); writer.Write(b); break;
                case short s: writer.Write((byte)Tag.Int16); writer.Write(s); break;
                case int i: writer.Write((byte)Tag.Int32); writer.Write(i); break;
                case long l: writer.Write((byte)Tag.Int64); writer.Write(l); break;
                case float f: writer.Write((byte)Tag.Single); writer.Write(f); break;
                case double d: writer.Write((byte)Tag.Double); writer.Write(d); break;
                case decimal n: writer.Write((byte)Tag.Decimal); writer.Write(n); break;
                case Guid id: writer.Write((byte)Tag.Guid); writer.Write(id.ToByteArray()); break;
                case DateOnly date: writer.Write((byte)Tag.Date); writer.Write(date.DayNumber); break;
                case TimeOnly time: writer.Write((byte)Tag.Time); writer.Write(time.Ticks); break;
                case DateTime timestamp when timestamp.Kind != DateTimeKind.Local:
                    writer.Write((byte)(timestamp.Kind == DateTimeKind.Utc ? Tag.UtcTimestamp : Tag.Timestamp));
                    writer.Write(timestamp.Ticks);
                    break;
                case string text when !text.Contains('\0'):
                    writer.Write((byte)Tag.String);
                    writer.Write(text);
                    break;
                case byte[] bytes:
                    writer.Write((byte)Tag.Binary);
                    writer.Write(bytes.Length);
                    writer.Write(bytes);
                    break;
                default: throw Invalid();
            }
        }
    }

    private static object?[] ReadValues(BinaryReader reader, CodecColumn[] columns, bool before)
    {
        if (columns.Length is < 1 or > 512 || reader.ReadInt32() != columns.Length)
        {
            throw Invalid();
        }

        var values = new object?[columns.Length];
        for (var index = 0; index < columns.Length; index++)
        {
            var column = columns[index];
            var tag = (Tag)reader.ReadByte();
            // CDC can omit unchanged MAX values in a before-update image.
            values[index] = (tag, column.Type) switch
            {
                (Tag.Null, _) when column.Source.KeyOrder == 0
                    && (column.Source.Nullable || before && column.Source.Length == -1) => null,
                (Tag.Boolean, NpgsqlDbType.Boolean) => reader.ReadByte() switch
                {
                    0 => false, 1 => true, _ => throw Invalid()
                },
                (Tag.Int16, NpgsqlDbType.Smallint) => reader.ReadInt16(),
                (Tag.Int32, NpgsqlDbType.Integer) => reader.ReadInt32(),
                (Tag.Int64, NpgsqlDbType.Bigint) => reader.ReadInt64(),
                (Tag.Single, NpgsqlDbType.Real) => reader.ReadSingle(),
                (Tag.Double, NpgsqlDbType.Double) => reader.ReadDouble(),
                (Tag.Decimal, NpgsqlDbType.Numeric) => reader.ReadDecimal(),
                (Tag.Guid, NpgsqlDbType.Uuid) => new Guid(ReadBytes(reader, 16)),
                (Tag.Date, NpgsqlDbType.Date) => DateOnly.FromDayNumber(reader.ReadInt32()),
                (Tag.Time, NpgsqlDbType.Time) => new TimeOnly(reader.ReadInt64()),
                (Tag.Timestamp, NpgsqlDbType.Timestamp) => new DateTime(reader.ReadInt64(), DateTimeKind.Unspecified),
                (Tag.UtcTimestamp, NpgsqlDbType.TimestampTz) => new DateTime(reader.ReadInt64(), DateTimeKind.Utc),
                (Tag.String, NpgsqlDbType.Text or NpgsqlDbType.Varchar) =>
                    Utf8.GetString(ReadBytes(reader, reader.Read7BitEncodedInt())),
                (Tag.Binary, NpgsqlDbType.Bytea) => ReadBytes(reader, reader.ReadInt32()),
                _ => throw Invalid()
            };

            if (values[index] is string text && text.Contains('\0'))
            {
                throw Invalid();
            }
        }

        return values;
    }

    private static byte[] ReadBytes(BinaryReader reader, int length)
    {
        var stream = reader.BaseStream;
        if (length < 0 || length > stream.Length - stream.Position) throw Invalid();
        var bytes = reader.ReadBytes(length);
        if (bytes.Length != length) throw Invalid();
        return bytes;
    }

    private static ReplicationException Invalid() =>
        new("Invalid distributor transaction format, commit LSN, or mapped row shape. The checkpoint was preserved.");
}
