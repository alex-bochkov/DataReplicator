namespace DataReplicator.Replication;

internal static class CdcOrdering
{
    public static CdcTransaction Assemble(Position position, IEnumerable<CdcRow> rows)
    {
        var changes = new List<Change>();
        foreach (var command in rows.OrderBy(row => row.Command).GroupBy(row => row.Command))
        {
            if (command.Key < 0)
            {
                throw InvalidOrder(position);
            }

            // The command ID orders commands. Sequence values distinguish row images inside one command.
            foreach (var sequence in command.OrderBy(row => row.Sequence).GroupBy(row => row.Sequence))
            {
                var images = sequence.OrderBy(row => row.Operation).ToArray();
                var first = images[0];
                if (first.Commit != position.Lsn)
                {
                    throw InvalidOrder(position);
                }

                if (images.Length == 1 && first.Operation is ChangeOperation.Insert or ChangeOperation.Delete)
                {
                    changes.Add(new Change(first.TableIndex, first.Operation, first.Values, null));
                }
                else if (images.Length == 2 && first.Operation == ChangeOperation.BeforeUpdate
                    && images[1].Operation == ChangeOperation.AfterUpdate
                    && first.Commit == images[1].Commit && first.TableIndex == images[1].TableIndex)
                {
                    changes.Add(new Change(first.TableIndex, ChangeOperation.AfterUpdate, images[1].Values, first.Values));
                }
                else
                {
                    throw InvalidOrder(position);
                }
            }
        }

        return new CdcTransaction(position, changes);
    }

    internal static CaptureOrderException InvalidOrder(Position position) => new(
        $"CDC images at {position.Lsn} have missing or ambiguous command ordering. The checkpoint was preserved.");
}
