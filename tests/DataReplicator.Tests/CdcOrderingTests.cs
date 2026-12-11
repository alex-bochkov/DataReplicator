using DataReplicator.Replication;

namespace DataReplicator.Tests;

public sealed class CdcOrderingTests
{
    [Fact]
    public void CommandOrderWinsAcrossTablesAndKeyUpdatesRetainTheOldImage()
    {
        var lsn = MakeLsn(10);
        var changes = CdcOrdering.Assemble(new Position(lsn, null), [
            new CdcRow(lsn, 1, 2, MakeLsn(1), ChangeOperation.AfterUpdate, [8, "updated"]),
            new CdcRow(lsn, 0, 1, MakeLsn(6), ChangeOperation.Insert, [1]),
            new CdcRow(lsn, 1, 2, MakeLsn(1), ChangeOperation.BeforeUpdate, [7, "old"])
        ]).Changes;

        Assert.Equal([0, 1], changes.Select(change => change.TableIndex));
        Assert.Equal(7, changes[1].Before![0]);
        Assert.Equal(8, changes[1].Values[0]);
    }

    [Theory]
    [InlineData((int)ChangeOperation.BeforeUpdate)]
    [InlineData((int)ChangeOperation.AfterUpdate)]
    public void UnpairedUpdateImagesAreRejected(int operation)
    {
        var lsn = MakeLsn(10);
        Assert.Throws<CaptureOrderException>(() => CdcOrdering.Assemble(new Position(lsn, null),
            [new CdcRow(lsn, 0, 1, MakeLsn(1), (ChangeOperation)operation, [1])]));
    }

    [Fact]
    public void DuplicateSequenceAndCommandAcrossTablesFailsClosed()
    {
        var lsn = MakeLsn(10);
        Assert.Throws<CaptureOrderException>(() => CdcOrdering.Assemble(new Position(lsn, null), [
            new CdcRow(lsn, 0, 1, MakeLsn(1), ChangeOperation.Insert, [1]),
            new CdcRow(lsn, 1, 1, MakeLsn(1), ChangeOperation.Insert, [2])
        ]));
    }

    [Fact]
    public void LsnOrderingCarriesAcrossByteBoundaries()
    {
        var a = new Lsn(Convert.FromHexString("000000007FFFFFFF00FF"));
        var b = new Lsn(Convert.FromHexString("000000007FFFFFFF0100"));
        Assert.True(b > a);
        Assert.Equal(b, new Lsn(b.ToArray()));
        Assert.Equal("0x000000007FFFFFFF0100", b.ToString());
    }

    private static Lsn MakeLsn(byte value) => new([0, 0, 0, 0, 0, 0, 0, 0, 0, value]);
}
