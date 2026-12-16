using System.Buffers.Binary;
using DataReplicator.Replication;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class DistributorBatchIntegrationTests
{
    public static bool Configured => RuntimeIntegrationTests.Configured;

    private static Position At(long index)
    {
        var bytes = new byte[10];
        BinaryPrimitives.WriteInt64BigEndian(bytes.AsSpan(2), index);
        return new Position(new Lsn(bytes), null);
    }

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task BatchFlushesRollBackTogetherAndReadAheadStopsAtFirstBadCommit() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            const int count = 2 * PostgresDistributor.PageSize + 1;
            var definition = new PipelineDefinition(Guid.NewGuid(), "test", "sql", "pg", [], "queue");
            var store = new PostgresDistributor(db, definition);
            var bound = new BoundPipeline(definition, [], [], "", "");
            var schema = new SourceSchema(Guid.NewGuid(), Guid.NewGuid(), true, []);
            await store.RegisterAsync(schema, "sql", At(1), token);
            var state = (await store.ReadAsync(token))!;
            var commits = Enumerable.Range(2, count).Select(i => new CdcTransaction(At(i), [])).ToArray();
            var end = At(count + 1);
            var window = new CdcWindow(end, DateTime.Now, end, commits, new Dictionary<string, Lsn>(), []);

            async Task Publish(long capacity)
            {
                await using var tx = await db.BeginTransactionAsync(token);
                Assert.True(await store.LockAsync(false, token));
                await store.PublishAsync(state, window, capacity, token);
                await tx.CommitAsync(token);
            }

            // Even after two full batches have been flushed, a quota violation
            // on the final record must roll back both batches.
            await Assert.ThrowsAnyAsync<ReplicationException>(() => Publish(26 * count - 1));
            Assert.Equal(At(1), (await store.ReadAsync(token))!.Captured);
            await Publish(26 * count);
            Assert.Equal(count, (await store.ReadAsync(token))!.Backlog);
            var cursor = store.OpenCursor(bound, end.Lsn);
            for (var index = 1; index <= count; index++)
                Assert.Equal(At(index + 1), (await cursor.ReadAsync(At(index).Lsn, count - index + 1, token)).Position);
            Assert.Equal(3, cursor.Reads);
            await Assert.ThrowsAsync<DataIntegrityException>(() => cursor.ReadAsync(At(1).Lsn, 1, token));

            var limit = store.OpenCursor(bound, At(3).Lsn);
            Assert.Equal(At(2), (await limit.ReadAsync(At(1).Lsn, 1, token)).Position);
            Assert.Equal(At(3), (await limit.ReadAsync(At(2).Lsn, 10, token)).Position);
            Assert.Equal(2, limit.Reads);
            await Assert.ThrowsAsync<DataIntegrityException>(() => limit.ReadAsync(At(3).Lsn, 10, token));

            await using var damage = new NpgsqlCommand("""
                UPDATE data_replicator_distributor.transactions
                SET payload_sha256=decode(repeat('00',32),'hex') WHERE sequence_number=2
                """, db);
            Assert.Equal(1, await damage.ExecuteNonQueryAsync(token));
            var corrupt = store.OpenCursor(bound, end.Lsn);
            Assert.Equal(At(2), (await corrupt.ReadAsync(At(1).Lsn, 64, token)).Position);
            var failure = await Assert.ThrowsAsync<TransactionApplyException>(() =>
                corrupt.ReadAsync(At(2).Lsn, 63, token));
            Assert.Equal(At(3).Lsn, failure.Lsn);
            Assert.Equal(1, corrupt.Reads);
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task BatchedReplayRollsBackBothTablesAndCheckpointOnRejectedAdvance() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            async Task Execute(string sql)
            {
                await using var cmd = new NpgsqlCommand(sql, db);
                await cmd.ExecuteNonQueryAsync(token);
            }

            await Execute("CREATE TABLE a(id int PRIMARY KEY); CREATE TABLE b(id int PRIMARY KEY)");
            var definition = new PipelineDefinition(Guid.NewGuid(), "guard", "sql", "pg",
                [new("dbo_A", "public", "a", [new("Id", "id")]), new("dbo_B", "public", "b", [new("Id", "id")])]);
            var id = new SourceColumn("Id", "int", 4, 10, 0, false, false, 1, 1, null, "int", 4, 10, 0);
            var schema = new SourceSchema(Guid.NewGuid(), Guid.NewGuid(), true,
                [new("dbo_A", "dbo", "A", 101, 201, true, 1, [id]), new("dbo_B", "dbo", "B", 102, 202, true, 1, [id])]);
            var target = new PostgresTarget(db, definition.Id);
            var bound = await ReplicationEngine.BindSchemaAsync(definition, schema, target, null, token);
            await target.EnsureStateAsync(token);
            await using (var seed = new NpgsqlCommand(
                "UPDATE data_replicator.pipeline_state SET applied_lsn=$1, binding_signature=$2", db))
            {
                seed.Parameters.AddWithValue(At(1).Lsn.ToArray());
                seed.Parameters.AddWithValue(bound.Signature);
                Assert.Equal(1, await seed.ExecuteNonQueryAsync(token));
            }

            // Fill one batch before the operation on the second table and the checkpoint.
            var first = Enumerable.Range(1, 256).Select(i => new Change(0, ChangeOperation.Insert, [i], null));
            Task Advance(Position expected, ChangeOperation final = ChangeOperation.Insert) =>
                target.AdvanceAsync(expected, At(3), bound.Signature, bound,
                    new CdcTransaction(At(3), [.. first, new Change(1, final, [7], null)]), token);

            async Task AssertUnchanged()
            {
                Assert.Equal(At(1), (await target.ReadStateAsync(null, false, token)).Checkpoint);
                await using var cmd = new NpgsqlCommand("SELECT NOT EXISTS (SELECT FROM a) AND NOT EXISTS (SELECT FROM b)", db);
                Assert.Equal(true, await cmd.ExecuteScalarAsync(token));
            }

            await Assert.ThrowsAsync<ReplicationException>(() => Advance(At(2)));
            await AssertUnchanged();

            await Execute("ALTER TABLE b ADD COLUMN extra text");
            await Assert.ThrowsAsync<ReinitializationRequiredException>(() => Advance(At(1)));
            await AssertUnchanged();
            await Execute("ALTER TABLE b DROP COLUMN extra");

            var missing = await Assert.ThrowsAsync<TransactionApplyException>(() => Advance(At(1), ChangeOperation.Delete));
            Assert.Equal(At(3).Lsn, missing.Lsn);
            await AssertUnchanged();

            await Execute("""
                CREATE FUNCTION suppress_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
                CREATE TRIGGER suppress BEFORE UPDATE OF applied_lsn ON data_replicator.pipeline_state
                    FOR EACH ROW EXECUTE FUNCTION suppress_checkpoint();
                """);
            var suppressed = await Assert.ThrowsAsync<TransactionApplyException>(() => Advance(At(1)));
            Assert.Equal(At(3).Lsn, suppressed.Lsn);
            await AssertUnchanged();
            await Execute("DROP TRIGGER suppress ON data_replicator.pipeline_state");

            await Advance(At(1));
            Assert.Equal(At(3), (await target.ReadStateAsync(null, false, token)).Checkpoint);
            await using var verify = new NpgsqlCommand("""
                SELECT count(*)=256 AND min(id)=1 AND max(id)=256 AND (SELECT id FROM b)=7 FROM a
                """, db);
            Assert.Equal(true, await verify.ExecuteScalarAsync(token));
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task OptimizedAdvanceRequiresAnExactUnpausedCheckpoint() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            var definition = new PipelineDefinition(Guid.NewGuid(), "guard", "sql", "pg", []);
            var bound = new BoundPipeline(definition, [], [], "", "bound");
            var target = new PostgresTarget(db, definition.Id);
            await target.EnsureStateAsync(token);
            await using var seed = new NpgsqlCommand("""
                UPDATE data_replicator.pipeline_state SET applied_lsn=$1, binding_signature='bound'
                """, db);
            seed.Parameters.AddWithValue(At(1).Lsn.ToArray());
            await seed.ExecuteNonQueryAsync(token);
            Task Advance(Position expected, string signature = "bound") =>
                target.AdvanceAsync(expected, At(3), signature, bound, null, token);
            await Assert.ThrowsAsync<ReplicationException>(() => Advance(At(2)));
            await Assert.ThrowsAsync<ReplicationException>(() => Advance(At(1), "different"));
            await Assert.ThrowsAsync<ReplicationException>(() => Advance(new(At(1).Lsn, new DateTime(2026, 1, 1))));
            await target.SetPausedAsync(true, token);
            await Assert.ThrowsAsync<ReplicationException>(() => Advance(At(1)));
            await target.SetPausedAsync(false, token);
            await Advance(At(1));
            Assert.Equal(At(3), (await target.ReadStateAsync(null, false, token)).Checkpoint);
        });
}

public sealed class FailoverRetryTests
{
    [Theory]
    [InlineData(2, 0, 2)]
    [InlineData(2, 2, 2)]
    [InlineData(2, 3, 4)]
    [InlineData(2, 8, 30)]
    [InlineData(1, 10000, 30)]
    [InlineData(90, 10, 90)]
    public void BriefFailuresKeepPollingAndLongOutagesBackOff(int poll, int failures, int seconds) =>
        Assert.Equal(TimeSpan.FromSeconds(seconds), PipelineWorker.RetryDelay(poll, failures));
}
