using System.Buffers.Binary;
using DataReplicator.Replication;
using NpgsqlTypes;

namespace DataReplicator.Tests;

public sealed class TransactionCodecTests
{
    private static readonly Lsn Commit = new(Convert.FromHexString("112233445566778899AA"));

    [Fact]
    public void AllNormalizedValuesAndOrderedChangesSurviveReplay()
    {
        var bound = Bind(
            [NpgsqlDbType.Integer, NpgsqlDbType.Text],
            [NpgsqlDbType.Bigint, NpgsqlDbType.Boolean, NpgsqlDbType.Smallint, NpgsqlDbType.Integer,
             NpgsqlDbType.Real, NpgsqlDbType.Double, NpgsqlDbType.Numeric, NpgsqlDbType.Uuid,
             NpgsqlDbType.Date, NpgsqlDbType.Time, NpgsqlDbType.Timestamp, NpgsqlDbType.TimestampTz,
             NpgsqlDbType.Varchar, NpgsqlDbType.Bytea, NpgsqlDbType.Text]);
        object?[] values =
        [
            long.MaxValue, true, (short)255, int.MinValue, -0f, double.Epsilon, 123456789012345678901234.5600m,
            Guid.Parse("018352e0-c909-484f-a898-a5d2a72c960e"), new DateOnly(2024, 2, 29), TimeOnly.MaxValue,
            new DateTime(638978457100123457, DateTimeKind.Unspecified),
            new DateTime(638978457100123457, DateTimeKind.Utc), "香港  𝄞 " + new string('a', 10000),
            new byte[] { 0, 255, 1 }, null
        ];
        var position = new Position(Commit, new DateTime(638978457100123456, DateTimeKind.Unspecified));
        var transaction = new CdcTransaction(position, [
            new Change(0, ChangeOperation.Insert, [7, ""], null),
            new Change(1, ChangeOperation.Insert, values, null),
            new Change(0, ChangeOperation.AfterUpdate, [8, "updated"], [7, ""]),
            new Change(0, ChangeOperation.Delete, [8, "updated"], null)
        ]);

        var encoded = TransactionCodec.Encode(transaction);
        var decoded = TransactionCodec.Decode(encoded, bound, Commit);
        Assert.Equal(position, decoded.Position);
        Assert.Equal([0, 1, 0, 0], decoded.Changes.Select(change => change.TableIndex));
        Assert.Equal([ChangeOperation.Insert, ChangeOperation.Insert, ChangeOperation.AfterUpdate, ChangeOperation.Delete],
            decoded.Changes.Select(change => change.Operation));
        Assert.Equal(7, decoded.Changes[2].Before![0]);
        Assert.Equal(8, decoded.Changes[2].Values[0]);
        var actual = decoded.Changes[1].Values;
        Assert.Equal(values, actual);
        Assert.Equal(decimal.GetBits((decimal)values[6]!), decimal.GetBits((decimal)actual[6]!));
        Assert.Equal(DateTimeKind.Unspecified, ((DateTime)actual[10]!).Kind);
        Assert.Equal(DateTimeKind.Utc, ((DateTime)actual[11]!).Kind);
        Assert.Equal(encoded, TransactionCodec.Encode(decoded));
    }

    [Fact]
    public void EmptyWindowHasStableVersionOneWatermarkBytes()
    {
        var watermark = new CdcTransaction(new Position(Commit, null), []);
        var payload = Convert.FromHexString("44525401112233445566778899AAFFFFFFFFFFFFFFFF00000000");
        Assert.Equal(payload, TransactionCodec.Encode(watermark));
        var decoded = TransactionCodec.Decode(payload, Bind([NpgsqlDbType.Integer]), Commit);
        Assert.Equal(watermark.Position, decoded.Position);
        Assert.Empty(decoded.Changes);
    }

    [Fact]
    public void RejectsTruncationUnknownVersionsTrailingBytesAndInvalidLengths()
    {
        var bound = Bind([NpgsqlDbType.Integer, NpgsqlDbType.Bytea]);
        var payload = TransactionCodec.Encode(new CdcTransaction(new Position(Commit, null), [
            new Change(0, ChangeOperation.Insert, [1, new byte[] { 0, 1 }], null)
        ]));
        for (var index = 0; index < payload.Length; index++)
        {
            Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(payload[..index], bound, Commit));
        }

        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode([.. payload, 1], bound, Commit));
        var version = payload.ToArray();
        version[3]++;
        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(version, bound, Commit));
        BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(payload.Length - 6), int.MaxValue);
        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(payload, bound, Commit));
    }

    [Fact]
    public void RejectsWrongCommitMappingNullKeysAndInvalidUpdateShapes()
    {
        var bound = Bind([NpgsqlDbType.Integer]);
        var position = new Position(Commit, null);
        var insert = new Change(0, ChangeOperation.Insert, [3], null);
        byte[] Encode(Change change) => TransactionCodec.Encode(new CdcTransaction(position, [change]));

        var other = new Lsn(Convert.FromHexString("112233445566778899AB"));
        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(Encode(insert), bound, other));
        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(Encode(insert with { TableIndex = 1 }), bound, Commit));
        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(Encode(insert with { Values = [3L] }), bound, Commit));
        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(Encode(insert with { Values = [null] }), bound, Commit));
        Assert.Throws<ReplicationException>(() => TransactionCodec.Decode(Encode(insert with { Values = [3, 4] }), bound, Commit));
        Assert.Throws<ReplicationException>(() => Encode(insert with { Operation = ChangeOperation.BeforeUpdate }));
        Assert.Throws<ReplicationException>(() => Encode(insert with { Operation = ChangeOperation.AfterUpdate }));
        Assert.Throws<ReplicationException>(() => Encode(insert with { Before = [1] }));
        Assert.Throws<ReplicationException>(() => Encode(insert with { Values = [new object()] }));
    }

    private static BoundPipeline Bind(params NpgsqlDbType[][] shapes)
    {
        var tables = shapes.Select((shape, index) =>
        {
            var columns = shape.Select((type, ordinal) =>
            {
                var name = $"c{ordinal}";
                var from = new SourceColumn(name, "test", -1, 0, 0, false, ordinal != 0,
                    ordinal == 0 ? 1 : 0, ordinal, null, null, null, null, null);
                var to = new TargetColumn(name, "test", -1, ordinal == 0, false, false, "", null);
                return new BoundColumn(from, to, type);
            }).ToArray();
            var mapping = new TableMapping($"cdc_{index}", "public", $"t{index}",
                columns.Select(column => new ColumnMapping(column.Source.Name, column.Target.Name)).ToArray());
            var source = new SourceTable(mapping.CaptureInstance, "dbo", mapping.TargetTable, index, index,
                true, 1, columns.Select(column => column.Source).ToArray());
            var target = new TargetTable((uint)index, "r", false, false, false, ["c0"],
                columns.Select(column => column.Target).ToArray());
            return new BoundTable(index, source, mapping, target, columns, [0]);
        }).ToArray();
        var definition = new PipelineDefinition(Guid.NewGuid(), "Codec", "source", "target",
            tables.Select(table => table.Mapping).ToArray());
        return new BoundPipeline(definition, tables, tables, "source", "bound");
    }
}
