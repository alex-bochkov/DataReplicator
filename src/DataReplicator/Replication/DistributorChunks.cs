using System.Security.Cryptography;

namespace DataReplicator.Replication;

internal sealed partial class PostgresDistributor
{
    private IncrementalHash StartDigest(Lsn previous)
    {
        var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        digest.AppendData(Id.ToByteArray());
        digest.AppendData(previous.ToArray());
        return digest;
    }

    // Deferred FK checks keep orphaned chunks from committing. Write one
    // envelope after the last byte, without buffering the entire payload.
    private async Task PublishChunksAsync(StagedChanges staged, Lsn previous, Lsn lsn, CancellationToken token)
    {
        using var digest = StartDigest(previous);
        var index = 0;
        foreach (var bytes in staged.Chunks())
        {
            digest.AppendData(bytes);
            await using var insert = Command("""
                INSERT INTO data_replicator_distributor.transaction_chunks(stream_id, commit_lsn, chunk_index, chunk_data)
                VALUES (@id, @lsn, @index, @bytes)
                """);
            insert.Parameters.AddWithValue("lsn", lsn.ToArray());
            insert.Parameters.AddWithValue("index", index++);
            insert.Parameters.AddWithValue("bytes", bytes);
            if (await insert.ExecuteNonQueryAsync(token) != 1) throw StagedChanges.Damaged();
        }
        await using var manifest = Command("""
            INSERT INTO data_replicator_distributor.transactions
                (stream_id, commit_lsn, previous_lsn, payload, payload_sha256, payload_bytes, sequence_number)
            SELECT @id, @lsn, @prior, '{"version":2,"format":"chunked"}'::jsonb, @digest, @bytes, captured_sequence+1
            FROM data_replicator_distributor.streams WHERE stream_id=@id
            """);
        manifest.Parameters.AddWithValue("lsn", lsn.ToArray());
        manifest.Parameters.AddWithValue("prior", previous.ToArray());
        manifest.Parameters.AddWithValue("digest", digest.GetHashAndReset());
        manifest.Parameters.AddWithValue("bytes", staged.Length);
        if (await manifest.ExecuteNonQueryAsync(token) != 1) throw StagedChanges.Damaged();
    }

    private async Task<CdcTransaction> ReadChunksAsync(BoundPipeline bound, Lsn previous, Lsn lsn,
        byte[] expectedDigest, int length, CancellationToken token)
    {
        FileStream? data = null;
        try
        {
            if (length is <= 0 or > StagedChanges.MaxBytes) throw StagedChanges.Damaged();
            data = StagedChanges.TemporaryFile();
            using var digest = StartDigest(previous);
            using var contents = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            await using (var select = Command("""
                SELECT chunk_index, chunk_data FROM data_replicator_distributor.transaction_chunks
                WHERE stream_id = @id AND commit_lsn = @lsn ORDER BY chunk_index
                """))
            {
                select.Parameters.AddWithValue("lsn", lsn.ToArray());
                await using var parts = await select.ExecuteReaderAsync(token);
                var index = 0;
                while (await parts.ReadAsync(token))
                {
                    var bytes = parts.GetFieldValue<byte[]>(1);
                    if (parts.GetInt32(0) != index++ || bytes.Length != Math.Min(StagedChanges.ChunkBytes, length - data.Position))
                        throw StagedChanges.Damaged();
                    digest.AppendData(bytes);
                    contents.AppendData(bytes);
                    data.Write(bytes);
                }
            }
            if (data.Position != length || !CryptographicOperations.FixedTimeEquals(digest.GetHashAndReset(), expectedDigest))
                throw StagedChanges.Damaged();
            var result = StagedChanges.FromChunks(bound, lsn, data, contents.GetHashAndReset(), token);
            data = null; // The transaction now owns the replay file.
            return result;
        }
        catch (ReplicationException error)
        {
            throw new TransactionApplyException(lsn, new DataIntegrityException(error.Message));
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            throw new TransactionApplyException(lsn, new ReplicationException(
                "Cannot stage this commit. Check free space and permissions on the service temp directory."));
        }
        finally { data?.Dispose(); }
    }
}
