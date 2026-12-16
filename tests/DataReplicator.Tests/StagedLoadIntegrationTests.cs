using System.Buffers.Binary;
using System.Diagnostics;
using DataReplicator.Replication;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class StagedLoadIntegrationTests(ITestOutputHelper output)
{
    public static bool Configured => RuntimeIntegrationTests.Configured;

    private static Lsn Key(int value)
    {
        Span<byte> bytes = stackalloc byte[10];
        bytes.Clear();
        BinaryPrimitives.WriteInt32BigEndian(bytes[6..], value);
        return new Lsn(bytes);
    }

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task VerifyEntireStagedCommitAndQuotaAtExactByteBoundary()
    {
        var large = Environment.GetEnvironmentVariable("DR_TEST_LARGE_COMMIT") == "1";
        var rows = large ? 1_000_001 : 4_097;
        var seconds = large ? 600 : 45;
        return RuntimeIntegrationTests.WithDatabase((db, _, token) =>
            RuntimeIntegrationTests.WithDatabase((subscriber, _, _) =>
                ExerciseAsync(db, subscriber, rows, token), seconds), seconds);
    }

    private async Task ExerciseAsync(NpgsqlConnection db, NpgsqlConnection subscriber, int rows, CancellationToken token)
    {
        var start = new Position(Key(1), null);
        var end = new Position(Key(2), null);
        var pipeline = new PipelineDefinition(Guid.NewGuid(), "Probe", "sql", "pg",
            [new("dbo_T", "public", "t", [new("Id", "id"), new("Label", "label")])], Distributor: "queue");
        var id = new SourceColumn("Id", "int", 4, 10, 0, false, false, 1, 1, null, "int", 4, 10, 0);
        var label = new SourceColumn("Label", "nvarchar", 160, 0, 0, false, true, 0, 2, null, "nvarchar", 160, 0, 0);
        var table = new SourceTable("dbo_T", "dbo", "T", 101, 201, true, 1, [id, label]);
        var schema = new SourceSchema(Guid.NewGuid(), Guid.NewGuid(), true, [table]);

        await using (var cmd = new NpgsqlCommand("CREATE TABLE t(id int PRIMARY KEY, label text)", subscriber))
            await cmd.ExecuteNonQueryAsync(token);
        var target = new PostgresTarget(subscriber, pipeline.Id);
        var bound = await ReplicationEngine.BindSchemaAsync(pipeline, schema, target, null, token);
        await target.EnsureStateAsync(token);
        await using (var cmd = new NpgsqlCommand(
            "UPDATE data_replicator.pipeline_state SET applied_lsn=@lsn,binding_signature=@sig", subscriber))
        {
            cmd.Parameters.AddWithValue("lsn", start.Lsn.ToArray());
            cmd.Parameters.AddWithValue("sig", bound.Signature);
            Assert.Equal(1, await cmd.ExecuteNonQueryAsync(token));
        }
        var store = new PostgresDistributor(db, pipeline);
        await store.RegisterAsync(schema, "db", start, token);
        await store.AcknowledgeAsync(start, token);
        var text = new string('a', 80);
        var sw = Stopwatch.StartNew();
        StagedChanges staged;
        using (var runs = new OrderedRuns(end, CapturePlan.Create(pipeline, schema)))
        {
            for (var i = 0; i < rows; ++i)
                runs.Add(new CdcRow(end.Lsn, 0, 1, Key(i), ChangeOperation.Insert, [i, text]));
            staged = runs.Complete(token);
        }

        var bytes = staged.Length;
        using (var window = new CdcWindow(end, DateTime.UtcNow, end,
            [new CdcTransaction(end, staged)], new Dictionary<string, Lsn>(), [rows]))
        {
            Assert.Equal(rows, staged.Count);
            await using (var rejected = await db.BeginTransactionAsync(token))
            {
                Assert.True(await store.LockAsync(false, token));
                var before = (await store.ReadAsync(token))!;
                await Assert.ThrowsAnyAsync<ReplicationException>(() => store.PublishAsync(before, window, bytes - 1, token));
                await rejected.RollbackAsync(token);
            }
            await using var publish = await db.BeginTransactionAsync(token);
            Assert.True(await store.LockAsync(false, token));
            var state = (await store.ReadAsync(token))!;
            Assert.Equal(start, state.Captured);
            Assert.Equal(0, state.Bytes);
            await store.PublishAsync(state, window, bytes, token);
            await publish.CommitAsync(token);
        }
        var published = sw.Elapsed;
        Assert.Equal(bytes, (await store.ReadAsync(token))!.Bytes);
        using (var next = await store.NextAsync(bound, start.Lsn, end.Lsn, token))
        {
            var i = 0;
            foreach (var change in next.Changes)
            {
                if ((int)change.Values[0]! != i || (string)change.Values[1]! != text)
                    Assert.Fail($"Ordered payload mismatch at change {i}.");
                i++;
            }
            Assert.Equal(rows, i);
            Assert.True(await target.TryLockAsync(token));
            try { await target.AdvanceAsync(start, end, bound.Signature, bound, next, token); }
            finally { await target.UnlockAsync(); }
            Assert.Equal(end, (await target.ReadStateAsync(null, false, token)).Checkpoint);
            await using var check = new NpgsqlCommand("""
                SELECT count(*)=@rows AND min(id)=0 AND max(id)=@rows-1
                    AND bool_and(label IS NOT DISTINCT FROM @value) FROM t
                """, subscriber);
            check.Parameters.AddWithValue("rows", rows);
            check.Parameters.AddWithValue("value", text);
            Assert.Equal(true, await check.ExecuteScalarAsync(token));
        }
        await store.AcknowledgeAsync(end, token);
        Assert.Equal(bytes, await store.PruneAsync(0, token));
        Assert.Equal(0, (await store.ReadAsync(token))!.Bytes);
        using var process = Process.GetCurrentProcess();
        output.WriteLine($"Changes {rows}, bytes {bytes}, stage and publish {published.TotalSeconds:F3}s, " +
            $"total {sw.Elapsed.TotalSeconds:F3}s, test host peak RSS {process.PeakWorkingSet64 / 1048576} MiB.");
    }
}
