namespace DataReplicator.Replication;

// SQL Server delivers each table in command/sequence/operation order, on one
// connection and one SNAPSHOT transaction. Keep one offset per nonempty table,
// not one object per row. Validate image pairing before the k-way merge.
internal sealed class OrderedRuns(Position commit, CapturePlan plan) : IDisposable
{
    private readonly FileStream runs = StagedChanges.TemporaryFile();
    private readonly List<(long Start, long End)> ranges = [];
    private readonly CodecColumn[][] projection =
        plan.Tables.Select(t => t.Columns.Select(ColumnTypes.Codec).ToArray()).ToArray();
    private StagingWriter? writer;
    private CdcRow? before;
    private int tableIndex = -1;
    private int count;

    public void Dispose()
    {
        try { writer?.Dispose(); }
        finally { runs.Dispose(); }
    }

    public void Add(CdcRow row)
    {
        if (row.Commit != commit.Lsn)
            throw new ReinitializationRequiredException("A captured transaction was missing from the CDC commit timeline.");
        if (row.Command < 0 || row.TableIndex < tableIndex) throw CdcOrdering.InvalidOrder(commit);
        if (row.TableIndex != tableIndex)
        {
            if (before is not null) throw CdcOrdering.InvalidOrder(commit);
            var start = writer?.Offset ?? 0;
            ranges.Add((start, start));
            tableIndex = row.TableIndex;
        }

        if (before is null && row.Operation == ChangeOperation.BeforeUpdate)
        {
            before = row;
            return;
        }

        Change change;
        if (before is null && row.Operation is ChangeOperation.Insert or ChangeOperation.Delete)
            change = new Change(row.TableIndex, row.Operation, row.Values, null);
        else if (before is not null && row.Operation == ChangeOperation.AfterUpdate
            && row.Command == before.Command && row.Sequence == before.Sequence)
            change = new Change(row.TableIndex, row.Operation, row.Values, before.Values);
        else throw CdcOrdering.InvalidOrder(commit);
        before = null;

        if (++count > StagedChanges.MaxChanges) throw StagedChanges.LimitExceeded();
        writer ??= new StagingWriter(runs);
        writer.Write(row.Command);
        writer.Write(row.Sequence.ToArray());
        TransactionCodec.WriteChange(writer, change);
        ranges[^1] = (ranges[^1].Start, writer.Offset);
        if (writer.Offset - 14L * count > StagedChanges.MaxBytes) throw StagedChanges.LimitExceeded();
    }

    public StagedChanges Complete(CancellationToken token)
    {
        if (before is not null || count == 0) throw CdcOrdering.InvalidOrder(commit);
        token.ThrowIfCancellationRequested();
        StagedChanges.Verify(runs, writer!.Checksum());
        var result = new StagedChanges(commit, projection);
        try
        {
            result.Write(count, Merge(token));
            return result;
        }
        catch
        {
            result.Dispose();
            throw;
        }
    }

    private IEnumerable<Change> Merge(CancellationToken token)
    {
        var heap = new PriorityQueue<(long Start, long End), (int Command, Lsn Sequence)>();
        using var reader = new BinaryReader(runs, TransactionCodec.Utf8, leaveOpen: true);
        void Enqueue(long start, long end)
        {
            if (start > end) throw StagedChanges.Damaged();
            if (start == end) return;
            if (runs.Position != start) runs.Position = start;
            var key = (reader.ReadInt32(), new Lsn(reader.ReadBytes(10)));
            heap.Enqueue((runs.Position, end), key);
        }

        foreach (var (start, end) in ranges) Enqueue(start, end);
        (int Command, Lsn Sequence) previous = (-1, default);
        while (heap.TryDequeue(out var range, out var key))
        {
            token.ThrowIfCancellationRequested();
            if (key.CompareTo(previous) <= 0) throw CdcOrdering.InvalidOrder(commit);
            previous = key;
            if (runs.Position != range.Start) runs.Position = range.Start;
            yield return TransactionCodec.ReadChange(reader, null, projection);
            Enqueue(runs.Position, range.End);
        }
    }
}
