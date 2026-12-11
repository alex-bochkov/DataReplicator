using DataReplicator.Replication;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class RuntimeIntegrationTests
{
    public static bool Configured => !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"));

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task SchedulerTakeoverPreservesControlRequestsWithoutRepeatingSnapshots() =>
        WithDatabase(async (db, connectionString, token) =>
        {
            await using var create = new NpgsqlCommand("""
                CREATE SCHEMA data_replicator_control;
                CREATE TABLE data_replicator_control.audit(node_id uuid,revision bigint,operation text);
                CREATE TABLE data_replicator_control.catalog(singleton bool,revision bigint);
                INSERT INTO data_replicator_control.catalog VALUES(true,1);
                """, db);
            await create.ExecuteNonQueryAsync(token);
            await ClusterRuntime.EnsureAsync(db, token);
            await using var standby = new NpgsqlConnection(connectionString);
            await standby.OpenAsync(token);
            Assert.True(await ClusterRuntime.TryLeadAsync(db, token));
            await ClusterRuntime.HeartbeatAsync(db, token);
            Assert.False(await ClusterRuntime.TryLeadAsync(standby, token));
            await Assert.ThrowsAsync<ReplicationException>(() => ClusterRuntime.HeartbeatAsync(standby, token));

            var pipeline = Guid.NewGuid();
            var other = Guid.NewGuid();
            var node = Guid.NewGuid();
            var view = new PipelineView(PipelinePhase.Streaming, null, Checkpoint: "0x1");
            Assert.True(await ClusterRuntime.QueueAsync(standby, pipeline, PipelineAction.Initialize, node, token));
            Assert.False(await ClusterRuntime.QueueAsync(db, pipeline, PipelineAction.Resume, node, token));
            Assert.Equal(PipelineAction.Initialize, await ClusterRuntime.PublishAsync(db, pipeline, node, view, false, token));
            Assert.True(await ClusterRuntime.QueueAsync(standby, other, PipelineAction.Pause, node, token));
            Assert.Equal(PipelineAction.Pause, await ClusterRuntime.PublishAsync(db, other, node, view, false, token));
            Assert.Equal("0x1", (await ClusterRuntime.ReadAsync(standby, token))[pipeline].Checkpoint);
            await db.CloseAsync();
            Assert.True(await ClusterRuntime.TryLeadAsync(standby, token));
            await ClusterRuntime.HeartbeatAsync(standby, token);
            await ClusterRuntime.RecoverAsync(standby, token);
            Assert.Null(await ClusterRuntime.PublishAsync(standby, pipeline, node, view, false, token));
            Assert.NotNull((await ClusterRuntime.ReadAsync(standby, token))[pipeline].ActionError);
            Assert.Equal(PipelineAction.Pause, await ClusterRuntime.PublishAsync(standby, other, node, view, false, token));
            Assert.Null(await ClusterRuntime.PublishAsync(standby, other, node, view, true, token));
            Assert.True(await ClusterRuntime.QueueAsync(standby, other, PipelineAction.Resume, node, token));
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task CapacityRollbackReplayWatermarksAndAcknowledgementPins() =>
        WithDatabase(async (db, _, token) =>
        {
            var pipeline = new PipelineDefinition(Guid.NewGuid(), "test", "source", "target", [], "queue");
            var subscriber = pipeline with { Id = Guid.NewGuid(), StreamId = pipeline.Id };
            var first = new PostgresDistributor(db, pipeline);
            var other = new PostgresDistributor(db, subscriber);
            var schema = new SourceSchema(Guid.NewGuid(), Guid.NewGuid(), true, []);
            var start = new Position(new Lsn(Convert.FromHexString("00000000000000000001")), null);
            var next = new Position(new Lsn(Convert.FromHexString("00000000000000000010")), null);
            var end = new Position(new Lsn(Convert.FromHexString("00000000000000000032")), null);
            await first.RegisterAsync(schema, "source", start, token);
            await first.AcknowledgeAsync(start, token);
            await other.RegisterAsync(schema, "source", start, token);
            var window = new CdcWindow(end, DateTime.Now, end, [new CdcTransaction(next, [])], new Dictionary<string, Lsn>(), []);
            var state = (await first.ReadAsync(token))!;
            async Task PublishAsync(long quota)
            {
                await using var tx = await db.BeginTransactionAsync(token);
                Assert.True(await first.LockAsync(false, token));
                await first.PublishAsync(state, window, quota, token);
                await tx.CommitAsync(token);
            }
            await Assert.ThrowsAsync<ReplicationException>(() => PublishAsync(30));
            Assert.Equal(start, (await first.ReadAsync(token))!.Captured);
            await PublishAsync(1000);
            var full = (await first.ReadAsync(token))!;
            Assert.Equal(end, full.Captured);
            Assert.Equal(2, full.Backlog);
            Assert.Equal(52, full.Bytes);
            var bound = new BoundPipeline(pipeline, [], [], "", "");
            Assert.Equal(next, (await first.NextAsync(bound, start.Lsn, end.Lsn, token)).Position);
            Assert.Equal(end, (await first.NextAsync(bound, next.Lsn, end.Lsn, token)).Position);
            await first.AcknowledgeAsync(end, token);
            await Assert.ThrowsAsync<ReplicationException>(() => first.RegisterAsync(schema, "source", next, token));
            Assert.Equal(start.Lsn, (await first.ReadAsync(token))!.Snapshot);
            Assert.Equal(0, await first.PruneAsync(0, token));
            await other.AcknowledgeAsync(next, token);
            Assert.Equal(26, await first.PruneAsync(0, token));
            Assert.Equal(next.Lsn, (await first.ReadAsync(token))!.Floor);
            Assert.Equal(1, (await other.ReadAsync(token))!.Backlog);
            await other.AcknowledgeAsync(end, token);
            Assert.Equal(0, await first.PruneAsync(24, token));
            Assert.Equal(26, await first.PruneAsync(0, token));
            var drained = (await first.ReadAsync(token))!;
            Assert.Equal(0, drained.Bytes);

            // After CDC expiration every enabled target must commit its own
            // replacement snapshot before capture can resume at a new floor.
            var early = new Position(new Lsn(Convert.FromHexString("00000000000000000042")), null);
            var later = new Position(new Lsn(Convert.FromHexString("00000000000000000052")), null);
            await first.RegisterAsync(schema, "source", early, token);
            await first.AcknowledgeAsync(early, token);
            Assert.False(await first.TryRebaseAsync(drained, token));
            await other.RegisterAsync(schema, "source", later, token);
            Assert.False(await first.TryRebaseAsync(drained, token));
            await other.AcknowledgeAsync(later, token);
            Assert.True(await first.TryRebaseAsync(drained, token));
            Assert.Equal(early.Lsn, (await first.ReadAsync(token))!.Floor);
            Assert.Equal(early.Lsn, (await first.ReadAsync(token))!.Captured.Lsn);
        });

    [Fact]
    public void AlertsSurfaceCapacityAndRetentionRiskWithoutFlaggingNewIdleCaptures()
    {
        var normal = new PipelineView(PipelinePhase.Streaming, null, RetentionMargin: TimeSpan.Zero,
            DistributionLag: TimeSpan.Zero, CapacityBytes: 100, BacklogBytes: 79);
        Assert.False(normal.HasAlert);
        Assert.True((normal with { BacklogBytes = 80 }).HasAlert);
        Assert.True((normal with { DistributionLag = TimeSpan.FromMinutes(2) }).HasAlert);
        Assert.True((normal with { CaptureError = "Offline" }).HasAlert);
        Assert.True((normal with { Tables = [new TableProgress("target", Validation: new("target", 2, 2, 1, 1))] }).HasAlert);
    }

    private static async Task WithDatabase(Func<NpgsqlConnection, string, CancellationToken, Task> test)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = deadline.Token;
        var name = "dr_runtime_" + Guid.NewGuid().ToString("N");
        var config = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"))
            { Database = "postgres", Pooling = false };
        await using var admin = new NpgsqlConnection(config.ConnectionString);
        await admin.OpenAsync(token);
        await using var create = new NpgsqlCommand($"CREATE DATABASE {Identifiers.Pg(name)}", admin);
        await create.ExecuteNonQueryAsync(token);
        try
        {
            config.Database = name;
            await using var db = new NpgsqlConnection(config.ConnectionString);
            await db.OpenAsync(token);
            await test(db, config.ConnectionString, token);
        }
        finally
        {
            await using var drop = new NpgsqlCommand($"DROP DATABASE {Identifiers.Pg(name)} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }
}
