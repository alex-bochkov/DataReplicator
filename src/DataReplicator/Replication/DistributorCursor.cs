using Npgsql;

namespace DataReplicator.Replication;

internal sealed partial class PostgresDistributor
{
    internal const int PageSize = 64;
    private const int PageBytes = 4 * 1024 * 1024;

    // The transaction and stream lock belong to the caller. A flush never commits.
    private static async Task FlushAsync(NpgsqlBatch pending, CancellationToken token)
    {
        await pending.ExecuteNonQueryAsync(token);
        for (var i = 0; i < pending.BatchCommands.Count; i++)
            if (pending.BatchCommands[i].RecordsAffected != 1)
                throw new ReplicationException("Missing distributor stream.");
        pending.BatchCommands.Clear();
    }

    internal Cursor OpenCursor(BoundPipeline bound, Lsn through) => new(this, bound, through);

    // Scope read-ahead to one drain attempt and one captured high watermark.
    // Hold encoded bytes only. Validate each envelope just before applying it,
    // so a bad subsequent commit cannot hide an earlier valid one.
    internal sealed class Cursor(PostgresDistributor store, BoundPipeline bound, Lsn through)
    {
        private sealed record Envelope(Lsn Commit, Lsn Previous, byte[] Payload, byte[] Digest);
        private readonly Queue<Envelope> page = new();
        private Lsn? delivered;
        internal int Reads { get; private set; }

        internal async Task<CdcTransaction> ReadAsync(Lsn after, int remaining, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            if (remaining <= 0 || after >= through || (delivered.HasValue && delivered != after))
                throw new DataIntegrityException("Invalid distributor cursor position or budget.");
            if (page.Count == 0) await FillAsync(after, remaining, token);
            if (!page.TryDequeue(out var row))
            {
                // Large and non-inline records use the single-commit path.
                // An absent record must still report a gap.
                var single = await store.NextAsync(bound, after, through, token, exactPredecessor: delivered.HasValue);
                delivered = single.Position.Lsn;
                return single;
            }

            if (delivered.HasValue && row.Previous != delivered)
                throw new TransactionApplyException(row.Commit, new DataIntegrityException("Broken distributor commit chain."));
            var next = store.Decode(bound, after, row.Commit, row.Previous, row.Payload, row.Digest);
            delivered = row.Commit;
            return next;
        }

        private async Task FillAsync(Lsn after, int remaining, CancellationToken token)
        {
            // Bound the indexed scan before computing cumulative sizes. Use the
            // actual bytea length, independent of retained-byte accounting.
            await using var command = store.Command("""
                WITH candidates AS (
                    SELECT commit_lsn,previous_lsn,payload_binary,payload_sha256
                    FROM data_replicator_distributor.transactions
                    WHERE stream_id=@id AND commit_lsn>@after AND commit_lsn<=@through
                    ORDER BY commit_lsn LIMIT @limit
                ), sized AS (
                    SELECT *, sum(CASE WHEN previous_lsn IS NULL OR payload_binary IS NULL
                                  THEN @budget+1 ELSE octet_length(payload_binary) END)
                            OVER (ORDER BY commit_lsn) AS cumulative_bytes
                    FROM candidates
                )
                SELECT commit_lsn, previous_lsn, payload_binary, payload_sha256
                FROM sized WHERE cumulative_bytes<=@budget ORDER BY commit_lsn
                """);
            command.Parameters.AddWithValue("after", after.ToArray());
            command.Parameters.AddWithValue("through", through.ToArray());
            command.Parameters.AddWithValue("limit", Math.Min(remaining, PageSize));
            command.Parameters.AddWithValue("budget", PageBytes);
            Reads++;
            await using var reader = await command.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
                page.Enqueue(new Envelope(new Lsn(reader.GetFieldValue<byte[]>(0)), new Lsn(reader.GetFieldValue<byte[]>(1)),
                    reader.GetFieldValue<byte[]>(2), reader.GetFieldValue<byte[]>(3)));
        }
    }
}
