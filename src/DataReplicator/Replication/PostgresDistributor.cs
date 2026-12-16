using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Replication;

internal sealed record SnapshotBoundary(Position Lower, Position Upper, DateTimeOffset SourceAnchor);

internal sealed record StreamState(SourceSchema Schema, Position Captured, Lsn Floor, long Bytes,
    DateTime CapturedAt, string? Owner, Lsn? Snapshot, Lsn? Acknowledged, long Backlog, string? PersistedSignature = null);

internal sealed partial class PostgresDistributor(NpgsqlConnection db, PipelineDefinition pipeline)
{
    private static readonly Lazy<string> Migration = new(() =>
    {
        using var stream = typeof(PostgresDistributor).Assembly.GetManifestResourceStream("postgres-distributor.sql")!;
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    });

    private Guid Id => pipeline.EffectiveStreamId;
    private NpgsqlCommand Command(string sql)
    {
        var command = new NpgsqlCommand(sql, db);
        command.Parameters.AddWithValue("id", Id);
        command.Parameters.AddWithValue("consumer", pipeline.Id);
        return command;
    }

    public async Task EnsureAsync(CancellationToken token)
    {
        await using var probe = Command("SELECT to_regclass('data_replicator_distributor.schema_version') IS NOT NULL");
        if (await probe.ExecuteScalarAsync(token) is true)
        {
            await using var verify = Command("SELECT max(version) FROM data_replicator_distributor.schema_version");
            var version = await verify.ExecuteScalarAsync(token);
            if (version is 3) return;
            if (version is not (1 or 2)) throw new ReplicationException("The distributor schema version is unsupported.");
        }
        await using var tx = await db.BeginTransactionAsync(token);
        await using var migration = Command("SELECT pg_advisory_xact_lock(4452968787691197275); " + Migration.Value);
        await migration.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
    }

    // The lock and all writes use a single physical session and transaction. A
    // dropped session cannot commit using a replacement connection or stale lease.
    public async Task<bool> LockAsync(bool wait, CancellationToken token)
    {
        await using var limits = Command("SET LOCAL synchronous_commit = on; SET LOCAL lock_timeout = '10s'");
        await limits.ExecuteNonQueryAsync(token);
        await using var command = Command(wait
            ? "SELECT pg_advisory_xact_lock(@key)"
            : "SELECT pg_try_advisory_xact_lock(@key)");
        command.Parameters.AddWithValue("key", BinaryPrimitives.ReadInt64BigEndian(Id.ToByteArray()));
        var result = await command.ExecuteScalarAsync(token);
        return wait || result is true;
    }

    private string Signature(SourceSchema schema, bool legacy = false) => BoundPipeline.Fingerprint(new
    {
        Source = SqlServerSource.Signature(schema, pipeline, legacy),
        Projection = pipeline.Tables.Select(t => new { t.CaptureInstance, Names = t.Columns.Select(c => c.Source) })
    });

    public async Task<StreamState?> ReadAsync(CancellationToken token)
    {
        await using var command = Command("""
            SELECT s.source_schema::text, s.capture_signature, s.captured_lsn, s.source_time,
                   s.floor_lsn, s.retained_bytes, s.captured_at, s.capture_node, c.snapshot_lsn, c.applied_lsn,
                   COALESCE(s.captured_sequence - (
                       SELECT t.sequence_number FROM data_replicator_distributor.transactions t
                       WHERE t.stream_id=s.stream_id AND t.commit_lsn > COALESCE(c.applied_lsn, s.floor_lsn)
                       ORDER BY t.commit_lsn LIMIT 1
                   ) + 1, 0)::bigint
            FROM data_replicator_distributor.streams s
            LEFT JOIN data_replicator_distributor.consumers c
              ON c.stream_id=s.stream_id AND c.consumer_id=@consumer AND c.enabled
            WHERE s.stream_id=@id
            """);
        await using var row = await command.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token)) return null;
        if (row.IsDBNull(0) || row.IsDBNull(2) || row.IsDBNull(4))
            throw new ReinitializationRequiredException("Incomplete distributor metadata. Restore the stream before continuing.");
        var schema = JsonSerializer.Deserialize<SourceSchema>(row.GetString(0))!;
        if (Signature(schema) != row.GetString(1) && Signature(schema, legacy: true) != row.GetString(1))
            throw new ReinitializationRequiredException("The distributor schema or ordered source projection changed.");
        Lsn At(int i) => new(row.GetFieldValue<byte[]>(i));
        return new StreamState(schema, new Position(At(2), row.IsDBNull(3) ? null : row.GetDateTime(3)),
            At(4), row.GetInt64(5), row.GetDateTime(6), row.IsDBNull(7) ? null : row.GetString(7),
            row.IsDBNull(8) ? null : At(8), row.IsDBNull(9) ? null : At(9), row.GetInt64(10), row.GetString(1));
    }

    // Register before publishing to the target. A crash can leave a conservative
    // retention pin. Only a committed target checkpoint may release it.
    public async Task RegisterAsync(SourceSchema schema, string database, Position snapshot, CancellationToken token,
        SnapshotBoundary? boundary = null)
    {
        await EnsureAsync(token);
        await using var tx = await db.BeginTransactionAsync(token);
        await LockAsync(true, token);
        var existing = await ReadAsync(token);
        if (existing?.Acknowledged > snapshot.Lsn)
            throw new ReplicationException("The proposed snapshot precedes this consumer's acknowledged checkpoint. Check restore history.");
        if (existing is not null && (existing.Floor > snapshot.Lsn || Signature(existing.Schema) != Signature(schema)))
            throw new ReplicationException("Snapshot and distributor lineage differ. Use a new stream for a changed source.");

        await using var create = Command("""
            INSERT INTO data_replicator_distributor.streams AS s
                (stream_id,source_identity,source_database,capture_signature,captured_lsn,captured_at,
                 source_schema,source_time,floor_lsn)
            VALUES (@id,@identity,@database,@signature,@lsn,clock_timestamp(),@schema,@time,@lsn)
            ON CONFLICT (stream_id) DO NOTHING;
            INSERT INTO data_replicator_distributor.consumers (stream_id,consumer_id,snapshot_lsn)
            VALUES (@id,@consumer,@lsn)
            ON CONFLICT (stream_id,consumer_id) DO UPDATE SET snapshot_lsn=excluded.snapshot_lsn, enabled=true;
            """);
        create.Parameters.AddWithValue("identity", schema.DatabaseId.ToString());
        create.Parameters.AddWithValue("database", database);
        create.Parameters.AddWithValue("signature", Signature(schema));
        create.Parameters.AddWithValue("lsn", snapshot.Lsn.ToArray());
        create.Parameters.AddWithValue("schema", NpgsqlDbType.Jsonb, JsonSerializer.Serialize(schema));
        create.Parameters.AddWithValue("time", NpgsqlDbType.Timestamp, (object?)snapshot.SourceTime ?? DBNull.Value);
        await create.ExecuteNonQueryAsync(token);
        if (boundary is not null)
        {
            if (boundary.Upper != snapshot)
                throw new ReplicationException("The snapshot marker does not match the staged endpoint.");
            await RecordMarkerAsync("snapshot", boundary, token);
        }
        await tx.CommitAsync(token);
    }

    public async Task RecordMarkerAsync(string kind, SnapshotBoundary boundary, CancellationToken token)
    {
        await using var marker = Command("""
            INSERT INTO data_replicator_distributor.markers
            (marker_id,stream_id,consumer_id,kind,lower_lsn,upper_lsn,source_anchor)
            VALUES (@marker,@id,@consumer,@kind,@lower,@upper,@anchor)
            """);
        marker.Parameters.AddWithValue("marker", Guid.NewGuid());
        marker.Parameters.AddWithValue("kind", kind);
        marker.Parameters.AddWithValue("lower", boundary.Lower.Lsn.ToArray());
        marker.Parameters.AddWithValue("upper", boundary.Upper.Lsn.ToArray());
        marker.Parameters.AddWithValue("anchor", boundary.SourceAnchor.UtcDateTime);
        await marker.ExecuteNonQueryAsync(token);
    }

    public async Task AcknowledgeAsync(Position checkpoint, CancellationToken token)
    {
        await using var command = Command("""
            UPDATE data_replicator_distributor.consumers c
            SET applied_lsn=@lsn, applied_at=clock_timestamp(), apply_node=@node
            FROM data_replicator_distributor.streams s
            WHERE c.stream_id=@id AND c.consumer_id=@consumer AND c.enabled AND s.stream_id=c.stream_id
              AND (@lsn <= s.captured_lsn OR @lsn=c.snapshot_lsn) AND @lsn >= s.floor_lsn
              AND (c.applied_lsn IS NULL OR c.applied_lsn <= @lsn)
            """);
        command.Parameters.AddWithValue("lsn", checkpoint.Lsn.ToArray());
        command.Parameters.AddWithValue("node", Environment.MachineName);
        if (await command.ExecuteNonQueryAsync(token) != 1)
            throw new ReplicationException("The distributor cannot acknowledge this destination checkpoint. Check restore history.");
    }

    // A lost CDC interval can only be crossed after every enabled destination
    // has published and acknowledged a fresh snapshot on the same lineage.
    // Use the earliest such snapshot so no subscriber misses a later change.
    public async Task<bool> TryRebaseAsync(StreamState previous, CancellationToken token)
    {
        await using var command = Command("""
            WITH eligible AS (
                SELECT snapshot_lsn FROM data_replicator_distributor.consumers
                WHERE stream_id=@id AND enabled
                ORDER BY snapshot_lsn ASC NULLS FIRST LIMIT 1
            )
            UPDATE data_replicator_distributor.streams s
            SET captured_lsn=e.snapshot_lsn, floor_lsn=e.snapshot_lsn,
                captured_at=clock_timestamp(),source_time=NULL,capture_node=@node
            FROM eligible e
            WHERE s.stream_id=@id AND captured_lsn=@prior AND e.snapshot_lsn>@prior
              AND NOT EXISTS (SELECT FROM data_replicator_distributor.consumers
                WHERE stream_id=@id AND enabled AND
                  (applied_lsn IS NULL OR snapshot_lsn IS NULL OR applied_lsn < snapshot_lsn))
            """);
        command.Parameters.AddWithValue("prior", previous.Captured.Lsn.ToArray());
        command.Parameters.AddWithValue("node", Environment.MachineName);
        return await command.ExecuteNonQueryAsync(token) == 1;
    }

    // Called by the sole publisher under the stream transaction lock. Delete a
    // bounded prefix only. NULL acknowledgements and paused subscribers pin it.
    public async Task<long> PruneAsync(int hours, CancellationToken token)
    {
        await using var command = Command("""
            WITH cut AS (
                SELECT applied_lsn AS safe
                FROM data_replicator_distributor.consumers WHERE stream_id=@id AND enabled
                ORDER BY applied_lsn ASC NULLS FIRST LIMIT 1
            ), candidates AS (
                SELECT commit_lsn, captured_at FROM data_replicator_distributor.transactions
                WHERE stream_id=@id AND commit_lsn <= (SELECT safe FROM cut)
                ORDER BY commit_lsn LIMIT 2048
            ), removed AS (
                DELETE FROM data_replicator_distributor.transactions t
                WHERE stream_id=@id AND commit_lsn IN (
                    SELECT commit_lsn FROM candidates WHERE captured_at < now() - @age
                ) RETURNING commit_lsn,payload_bytes
            ), totals AS (
                SELECT sum(payload_bytes) AS bytes, (SELECT commit_lsn FROM removed ORDER BY commit_lsn DESC LIMIT 1) AS last_lsn FROM removed
            )
            UPDATE data_replicator_distributor.streams s SET retained_bytes=s.retained_bytes-totals.bytes,
                floor_lsn=greatest(s.floor_lsn,totals.last_lsn)
            FROM totals WHERE s.stream_id=@id AND totals.bytes IS NOT NULL RETURNING totals.bytes
            """);
        command.Parameters.AddWithValue("age", TimeSpan.FromHours(hours));
        return await command.ExecuteScalarAsync(token) is long bytes ? bytes : 0;
    }

    public async Task PublishAsync(StreamState stream, CdcWindow window, long capacity, CancellationToken token)
    {
        var prior = stream.Captured.Lsn;
        if (window.Through.Lsn == prior && window.Transactions.Count == 0) return;
        if (window.Through.Lsn <= prior || window.Head.Lsn < window.Through.Lsn)
            throw new DataIntegrityException("Invalid distributor capture range.");

        // CDC LSNs are sparse. A watermark closes a window ending in unmapped
        // changes. The predecessor allows subscribers to detect holes on replay.
        var commits = window.Transactions.AsEnumerable();
        if (window.Transactions.LastOrDefault()?.Position.Lsn != window.Through.Lsn)
            commits = commits.Append(new CdcTransaction(window.Through, []));

        long total = 0;
        var count = 0;
        await using var pending = new NpgsqlBatch(db);
        long buffered = 0;
        foreach (var item in commits)
        {
            if (item.Position.Lsn <= prior || item.Position.Lsn > window.Through.Lsn)
                throw new DataIntegrityException("Unordered distributor commit.");
            if (item.Changes is StagedChanges staged)
            {
                if (window.Transactions.Count != 1 || item.Position != window.Through)
                    throw new DataIntegrityException("A staged commit requires an isolated capture window.");
                total = staged.Length;
                if (stream.Bytes + total > capacity)
                    throw new DistributorCapacityException(staged.Length, 0);
                await PublishChunksAsync(staged, prior, item.Position.Lsn, token);
                count = 1;
                prior = item.Position.Lsn;
                continue;
            }
            var payload = TransactionCodec.Encode(item);
            total += payload.Length;
            if (stream.Bytes + total > capacity)
                throw new DistributorCapacityException(payload.Length, count);
            if (buffered > 0 && buffered + payload.Length > PageBytes)
            {
                await FlushAsync(pending, token);
                buffered = 0;
            }
            var append = new NpgsqlBatchCommand("""
                INSERT INTO data_replicator_distributor.transactions
                    (stream_id,commit_lsn,previous_lsn,payload,payload_binary,payload_sha256,payload_bytes,sequence_number)
                SELECT @id,@lsn,@prior,'{"version":1}'::jsonb,@payload,@digest,@bytes,captured_sequence+@offset
                FROM data_replicator_distributor.streams WHERE stream_id=@id
                """);
            append.Parameters.AddWithValue("id", Id);
            append.Parameters.AddWithValue("lsn", item.Position.Lsn.ToArray());
            append.Parameters.AddWithValue("prior", prior.ToArray());
            append.Parameters.AddWithValue("payload", payload);
            append.Parameters.AddWithValue("digest", Digest(prior, payload));
            append.Parameters.AddWithValue("bytes", payload.Length);
            append.Parameters.AddWithValue("offset", ++count);
            pending.BatchCommands.Add(append);
            buffered += payload.Length;
            if (pending.BatchCommands.Count == PageSize || buffered >= PageBytes)
            {
                await FlushAsync(pending, token);
                buffered = 0;
            }
            prior = item.Position.Lsn;
        }
        if (pending.BatchCommands.Count > 0) await FlushAsync(pending, token);

        await using var advance = Command("""
            UPDATE data_replicator_distributor.streams SET captured_lsn=@lsn, captured_at=clock_timestamp(),
                retained_bytes=retained_bytes+@bytes, captured_sequence=captured_sequence+@count,
                source_time=@time, capture_node=@node
            WHERE stream_id=@id AND captured_lsn=@previous AND capture_signature=@signature
            """);
        advance.Parameters.AddWithValue("lsn", prior.ToArray());
        advance.Parameters.AddWithValue("bytes", total);
        advance.Parameters.AddWithValue("count", count);
        advance.Parameters.AddWithValue("previous", stream.Captured.Lsn.ToArray());
        advance.Parameters.AddWithValue("signature", stream.PersistedSignature ?? Signature(stream.Schema));
        advance.Parameters.AddWithValue("time", NpgsqlDbType.Timestamp, (object?)window.Through.SourceTime ?? DBNull.Value);
        advance.Parameters.AddWithValue("node", Environment.MachineName);
        if (await advance.ExecuteNonQueryAsync(token) != 1)
            throw new ReplicationException("Capture ownership or checkpoint changed. Reload the stream.");
    }

    private byte[] Digest(Lsn prior, byte[] bytes)
    {
        using var digest = StartDigest(prior);
        digest.AppendData(bytes);
        return digest.GetHashAndReset();
    }

    public async Task<CdcTransaction> NextAsync(BoundPipeline bound, Lsn after, Lsn through, CancellationToken token,
        bool exactPredecessor = false)
    {
        await using var command = Command("""
            SELECT commit_lsn,previous_lsn,payload_binary,payload_sha256,payload_bytes,
                   payload = '{"version":2,"format":"chunked"}'::jsonb
            FROM data_replicator_distributor.transactions
            WHERE stream_id=@id AND commit_lsn>@after AND commit_lsn<=@through
            ORDER BY commit_lsn LIMIT 1
            """);
        command.Parameters.AddWithValue("after", after.ToArray());
        command.Parameters.AddWithValue("through", through.ToArray());
        await using var row = await command.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token) || row.IsDBNull(1))
            throw new DataIntegrityException("The distributor is missing a required commit. Restore the stream before resuming.");
        var lsn = new Lsn(row.GetFieldValue<byte[]>(0));
        var previous = new Lsn(row.GetFieldValue<byte[]>(1));
        if (exactPredecessor && previous != after)
            throw new TransactionApplyException(lsn, new DataIntegrityException("Broken distributor commit chain."));
        if (row.IsDBNull(2))
        {
            if (previous > after || row.IsDBNull(4) || !row.GetBoolean(5))
                throw new TransactionApplyException(lsn, StagedChanges.Damaged());
            var digest = row.GetFieldValue<byte[]>(3);
            var length = row.GetInt32(4);
            await row.CloseAsync();
            return await ReadChunksAsync(bound, previous, lsn, digest, length, token);
        }
        var payload = row.GetFieldValue<byte[]>(2);
        return Decode(bound, after, lsn, previous, payload, row.GetFieldValue<byte[]>(3));
    }

    private CdcTransaction Decode(BoundPipeline bound, Lsn after, Lsn lsn, Lsn previous, byte[] payload, byte[] digest)
    {
        // A subscriber's initial snapshot or validation marker may lie between
        // two stored commits. A predecessor above the checkpoint means a hole.
        if (previous > after || !CryptographicOperations.FixedTimeEquals(Digest(previous, payload), digest))
            throw new TransactionApplyException(lsn, new DataIntegrityException("Distributor sequence or checksum mismatch. The checkpoint was preserved."));
        try { return TransactionCodec.Decode(payload, bound, lsn); }
        catch (ReplicationException error)
        {
            throw new TransactionApplyException(lsn, new DataIntegrityException(error.Message));
        }
    }
}
