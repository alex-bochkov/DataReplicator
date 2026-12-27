using NpgsqlTypes;

namespace DataReplicator.Replication;

internal static class ColumnTypes
{
    public static NpgsqlDbType Bind(SourceColumn source, TargetColumn target)
    {
        if (source.Computed || source.ChangeType is null || source.Nullable && target.NotNull || target.Generated || target.Identity == "a")
        {
            throw Incompatible(source, target);
        }

        var (postgres, type) = Projection(source, target.Type);
        if (target.Type != postgres || !CompatibleChangeType(source)
            || type == NpgsqlDbType.Text && target.Type is not ("text" or "varchar")
            || !FitsTypeModifier(source, target, type))
        {
            throw Incompatible(source, target);
        }

        if (source.KeyOrder > 0 && (type is NpgsqlDbType.Real or NpgsqlDbType.Double
            || (source.Type is "datetime2" or "time" or "datetimeoffset") && source.Scale > 6))
        {
            throw new ReplicationException($"The key column {source.Name} requires an exact target representation.");
        }

        return target.Type == "varchar" ? NpgsqlDbType.Varchar : type;
    }

    public static CodecColumn Codec(SourceColumn source) => new(source, Projection(source, "text").Type);

    public static string TargetTypeSql(SourceColumn source)
    {
        var type = Projection(source, "text");
        var name = Identifiers.Pg("pg_catalog", type.Name);
        return type.Type == NpgsqlDbType.Numeric
            ? FormattableString.Invariant($"{name}({source.Precision},{source.Scale})")
            : name;
    }

    private static (string Name, NpgsqlDbType Type) Projection(SourceColumn source, string textType) =>
        source.Type switch
        {
            "bit" => ("bool", NpgsqlDbType.Boolean),
            "tinyint" or "smallint" => ("int2", NpgsqlDbType.Smallint),
            "int" => ("int4", NpgsqlDbType.Integer),
            "bigint" => ("int8", NpgsqlDbType.Bigint),
            "real" => ("float4", NpgsqlDbType.Real),
            "float" => ("float8", NpgsqlDbType.Double),
            "decimal" or "numeric" or "money" or "smallmoney" when source.Precision <= 28
                => ("numeric", NpgsqlDbType.Numeric),
            "varchar" or "nvarchar" or "char" or "nchar" => (textType, NpgsqlDbType.Text),
            "binary" or "varbinary" or "timestamp" => ("bytea", NpgsqlDbType.Bytea),
            "uniqueidentifier" => ("uuid", NpgsqlDbType.Uuid),
            "date" => ("date", NpgsqlDbType.Date),
            "time" => ("time", NpgsqlDbType.Time),
            "smalldatetime" or "datetime" or "datetime2" => ("timestamp", NpgsqlDbType.Timestamp),
            "datetimeoffset" => ("timestamptz", NpgsqlDbType.TimestampTz),
            _ => throw new ReplicationException($"Unsupported SQL Server type for {source.Name} ({source.Type}).")
        };

    public static object? Normalize(BoundColumn column, object value) => Normalize(column.Source, value);

    public static object? Normalize(SourceColumn column, object value)
    {
        if (value is DBNull)
        {
            return null;
        }

        return value switch
        {
            byte tiny => (short)tiny,
            DateTime date when column.Type == "date" => DateOnly.FromDateTime(date),
            DateTime date when column.Type is "datetime2" or "datetime" or "smalldatetime" => DateTime.SpecifyKind(date, DateTimeKind.Unspecified),
            DateTimeOffset timestamp => timestamp.UtcDateTime,
            TimeSpan time => TimeOnly.FromTimeSpan(time),
            string valueText when valueText.Contains('\0') => throw new ReplicationException(
                $"Column {column.Name} contains a NUL character that PostgreSQL cannot store as text."),
            _ => value
        };
    }

    private static bool CompatibleChangeType(SourceColumn source)
    {
        if (source.Type == "timestamp")
        {
            return source.ChangeType is "binary" or "timestamp" && source.ChangeLength == 8;
        }

        return source.ChangeType == source.Type && source.ChangeLength == source.Length
            && source.ChangePrecision == source.Precision && source.ChangeScale == source.Scale;
    }

    private static bool FitsTypeModifier(SourceColumn source, TargetColumn target, NpgsqlDbType type)
    {
        if (target.TypeModifier < 0)
        {
            return true;
        }

        if (type == NpgsqlDbType.Numeric)
        {
            var modifier = target.TypeModifier - 4;
            var precision = modifier >> 16;
            var scale = ((modifier & 2047) ^ 1024) - 1024;
            return scale >= source.Scale && precision - scale >= source.Precision - source.Scale;
        }

        if (type == NpgsqlDbType.Text && target.Type == "varchar")
        {
            var characters = source.Type is "nvarchar" or "nchar" ? source.Length / 2 : source.Length;
            return source.Length > 0 && target.TypeModifier - 4 >= characters;
        }

        return type is not (NpgsqlDbType.Timestamp or NpgsqlDbType.TimestampTz or NpgsqlDbType.Time)
            || target.TypeModifier >= Math.Min((int)source.Scale, 6);
    }

    private static ReplicationException Incompatible(SourceColumn source, TargetColumn target) =>
        new($"Cannot map {source.Name} ({source.Type}) to {target.Name} ({target.Type}). Check CDC shape, nullability, and precision.");
}
