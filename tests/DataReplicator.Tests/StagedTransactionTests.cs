using DataReplicator.Replication;

namespace DataReplicator.Tests;

public sealed class StagedTransactionTests
{
    private static readonly Position Commit = new(Key(100), new DateTime(2026, 1, 2, 3, 4, 5));
    private static Lsn Key(byte id) => new([0, 0, 0, 0, 0, 0, 0, 0, 0, id]);
    private static readonly SourceColumn Id = new("Id", "int", 4, 10, 0, false, false, 1, 1, null, "int", 4, 10, 0);
    private static readonly SourceColumn Value = new("V", "nvarchar", -1, 0, 0, false, true, 0, 2, null, "nvarchar", -1, 0, 0);
    private static CaptureTable Table(int index) => new(index,
        new SourceTable($"dbo_T{index}", "dbo", $"T{index}", index, 10 + index, true, 1, [Id, Value]), [Id, Value]);
    private static readonly CapturePlan Plan = new(new(Guid.NewGuid(), "Test", "sql", "pg", []), "", [Table(0), Table(1)]);
    private static CdcRow Row(int table, int command, byte sequence, int id, ChangeOperation op = ChangeOperation.Insert) =>
        new(Commit.Lsn, table, command, Key(sequence), op, [id, $"value {id} ✓"]);

    [Fact]
    public void KWayMergePreservesMappedOrderUpdateImagesAndInlineWireBytes()
    {
        CdcRow[] rows =
        [
            Row(0, 1, 2, 1), Row(0, 2, 1, 1, ChangeOperation.BeforeUpdate),
            Row(0, 2, 1, 7, ChangeOperation.AfterUpdate), Row(0, 4, 4, 7, ChangeOperation.Delete),
            Row(1, 1, 1, 3), Row(1, 2, 2, 4), Row(1, 3, 1, 5)
        ];
        using var runs = new OrderedRuns(Commit, Plan);
        foreach (var row in rows) runs.Add(row);
        using var staged = runs.Complete(CancellationToken.None);
        using var normal = CdcOrdering.Assemble(Commit, rows);
        Assert.Equal([3, 3], staged.TableCounts);
        Assert.Equal([3, 1, 7, 4, 5, 7], staged.Select(c => (int)c.Values[0]!));
        Assert.Equal(1, staged[2].Before![0]);
        Assert.Equal("value 7 ✓", staged[2].Values[1]);
        Assert.Equal(TransactionCodec.Encode(normal), staged.Chunks().SelectMany(bytes => bytes).ToArray());
        Assert.Throws<ReplicationException>(() => TransactionCodec.Encode(new CdcTransaction(Commit, staged)));
    }

    [Fact]
    public void StagingRejectsAmbiguousMissingOutOfOrderAndMixedCommitImages()
    {
        void Invalid(params CdcRow[] rows)
        {
            using var runs = new OrderedRuns(Commit, Plan);
            Assert.Throws<CaptureOrderException>(() =>
            {
                foreach (var row in rows) runs.Add(row);
                using var ignored = runs.Complete(CancellationToken.None);
            });
        }
        Invalid(Row(0, -1, 1, 0));
        Invalid(Row(0, 1, 2, 1), Row(0, 1, 1, 3));
        Invalid(Row(0, 1, 1, 1), Row(1, 1, 1, 2));
        Invalid(Row(0, 1, 1, 1, ChangeOperation.BeforeUpdate));
        Invalid(Row(0, 1, 1, 1, ChangeOperation.AfterUpdate));
        Invalid(Row(0, 1, 1, 1, ChangeOperation.BeforeUpdate), Row(1, 1, 1, 2, ChangeOperation.AfterUpdate));
        Invalid(Row(0, 1, 1, 1, ChangeOperation.BeforeUpdate), Row(0, 1, 2, 2, ChangeOperation.AfterUpdate));
        using var runs = new OrderedRuns(Commit, Plan);
        Assert.Throws<ReinitializationRequiredException>(() => runs.Add(Row(0, 1, 1, 1) with { Commit = Key(99) }));
    }

    [Fact]
    public void TempFileDamageCannotBeAcceptedAsAValidReencodedValue()
    {
        using var data = StagedChanges.TemporaryFile();
        using var writer = new StagingWriter(data);
        TransactionCodec.WriteHeader(writer, Commit, 1);
        TransactionCodec.WriteChange(writer, new Change(0, ChangeOperation.Insert, [1, "a"], null));
        var checksum = writer.Checksum();
        StagedChanges.Verify(data, checksum);
        data.Position = data.Length - 1;
        data.WriteByte((byte)'b');
        Assert.Throws<DataIntegrityException>(() => StagedChanges.Verify(data, checksum));
    }

    [Fact]
    public void StagedPayloadsAreBoundedCancelableAndOwnedByTheWindow()
    {
        using var runs = new OrderedRuns(Commit, Plan);
        var lob = new string('x', 300_000);
        for (var i = 0; i < 8; i++) runs.Add(Row(0, i, 1, i) with { Values = [i, lob] });
        Assert.Throws<OperationCanceledException>(() => runs.Complete(new CancellationToken(true)));
        var staged = runs.Complete(CancellationToken.None);
        using (var window = new CdcWindow(Commit, DateTime.UtcNow, Commit, [new CdcTransaction(Commit, staged)],
            new Dictionary<string, Lsn>(), staged.TableCounts))
        {
            var sizes = staged.Chunks().Select(data => data.Length).ToArray();
            Assert.Equal(3, sizes.Length);
            Assert.Equal(staged.Length, sizes.Sum());
            Assert.All(sizes, bytes => Assert.InRange(bytes, 1, StagedChanges.ChunkBytes));
            Assert.Throws<ReplicationException>(() => staged.Write(StagedChanges.MaxChanges + 1, []));
        }
        Assert.Throws<ObjectDisposedException>(() => staged.Length);
        using var file = StagedChanges.TemporaryFile();
        var path = file.Name;
        file.Dispose();
        Assert.False(File.Exists(path));
    }
}
