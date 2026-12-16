using System.Collections;
using System.Security.Cryptography;

namespace DataReplicator.Replication;

// A staged commit is private to one reader. Only the distributor transaction
// or the destination checkpoint is durable. A restarted reader re-reads CDC.
internal sealed class StagedChanges : IReadOnlyList<Change>, IDisposable
{
    internal const int MaxBytes = 1024 * 1024 * 1024;
    internal const int MaxChanges = 10_000_000;
    internal const int ChunkBytes = 1024 * 1024;
    private readonly FileStream file;
    private readonly CodecColumn[][] columns;
    private readonly Position position;
    private byte[]? checksum;

    public int Count { get; private set; }
    public int[] TableCounts { get; }
    public int Length => checked((int)file.Length);

    internal StagedChanges(Position position, CodecColumn[][] columns, FileStream? input = null)
    {
        file = input ?? TemporaryFile();
        this.position = position;
        this.columns = columns;
        TableCounts = new int[columns.Length];
    }

    internal static FileStream TemporaryFile()
    {
        var path = Path.Combine(Path.GetTempPath(), $"dr-{Guid.NewGuid():N}.tmp");
        var options = new FileStreamOptions
        {
            Mode = FileMode.CreateNew, Access = FileAccess.ReadWrite, Share = FileShare.None,
            BufferSize = 64 * 1024, Options = FileOptions.DeleteOnClose
        };
        if (!OperatingSystem.IsWindows()) options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        var file = new FileStream(path, options);
        try
        {
            // Unlink immediately on Unix so even SIGKILL leaves no named file.
            if (!OperatingSystem.IsWindows()) File.Delete(path);
            return file;
        }
        catch
        {
            file.Dispose();
            throw;
        }
    }

    public void Dispose() => file.Dispose();

    internal static ReplicationException LimitExceeded() =>
        new("One source commit exceeds the disk staging limit of 1 GiB or 10 million changes. The checkpoint was preserved.");

    internal void Write(int count, IEnumerable<Change> ordered)
    {
        if (count <= 0 || count > MaxChanges) throw LimitExceeded();
        using var writer = new StagingWriter(file);
        TransactionCodec.WriteHeader(writer, position, count);
        foreach (var change in ordered)
        {
            TransactionCodec.WriteChange(writer, change);
            if (writer.Offset > MaxBytes) throw LimitExceeded();
            TableCounts[change.TableIndex]++;
            Count++;
        }
        if (Count != count) throw Damaged();
        checksum = writer.Checksum();
    }

    public Change this[int index] => (uint)index < (uint)Count
        ? this.SkipByReading(index) : throw new ArgumentOutOfRangeException(nameof(index));

    private Change SkipByReading(int index)
    {
        foreach (var change in this)
            if (index-- == 0) return change;
        throw Damaged();
    }

    public IEnumerator<Change> GetEnumerator()
    {
        Verify(file, checksum);
        file.Position = 0;
        using var reader = new BinaryReader(file, TransactionCodec.Utf8, leaveOpen: true);
        if (TransactionCodec.ReadHeader(reader, position.Lsn, MaxChanges) != (position, Count)) throw Damaged();
        for (var i = 0; i < Count; ++i) yield return TransactionCodec.ReadChange(reader, null, columns);
        if (file.Position != file.Length) throw Damaged();
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    // Reuse one buffer. The publisher awaits each INSERT before reading the next part.
    internal IEnumerable<byte[]> Chunks()
    {
        Verify(file, checksum);
        file.Position = 0;
        var buffer = new byte[Math.Min(Length, ChunkBytes)];
        while (file.Position < file.Length)
        {
            var remaining = (int)(file.Length - file.Position);
            if (remaining < buffer.Length) buffer = new byte[remaining];
            file.ReadExactly(buffer);
            yield return buffer;
        }
    }

    internal static CdcTransaction FromChunks(BoundPipeline bound, Lsn lsn, FileStream data, byte[] checksum, CancellationToken token)
    {
        Verify(data, checksum);
        data.Position = 0;
        using var reader = new BinaryReader(data, TransactionCodec.Utf8, leaveOpen: true);
        var (position, count) = TransactionCodec.ReadHeader(reader, lsn, MaxChanges);
        if (count <= 0) throw Damaged();
        var staged = new StagedChanges(position, bound.Tables.Select(t => (CodecColumn[])t.Columns).ToArray(), data);
        for (var i = 0; i < count; i++)
        {
            token.ThrowIfCancellationRequested();
            var change = TransactionCodec.ReadChange(reader, bound, null);
            staged.TableCounts[change.TableIndex]++;
        }
        if (data.Position != data.Length) throw Damaged();
        staged.Count = count;
        staged.checksum = checksum;
        return new CdcTransaction(position, staged);
    }

    internal static void Verify(FileStream file, byte[]? checksum)
    {
        file.Position = 0;
        if (checksum is null || !CryptographicOperations.FixedTimeEquals(checksum, SHA256.HashData(file))) throw Damaged();
    }

    internal static DataIntegrityException Damaged() =>
        new("Incomplete or damaged staged transaction. The checkpoint was preserved.");
}
