using DataReplicator.Replication;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class RuntimeIntegrationTests
{
    public static bool Configured => !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"));

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task SchedulerPublishesAndClaimsOnlyAfterSynchronousCommit() =>
        WithDatabase(async (db, _, token) =>
        {
            async Task Execute(string sql)
            {
                await using var command = new NpgsqlCommand(sql, db);
                await command.ExecuteNonQueryAsync(token);
            }

            await Execute("CREATE SCHEMA data_replicator_control");
            await ClusterRuntime.EnsureAsync(db, token);
            var pipeline = Guid.NewGuid();
            var node = Guid.NewGuid();
            var view = new PipelineView(PipelinePhase.Streaming, null, Checkpoint: "0x1");
            await using (var seed = new NpgsqlCommand(
                "INSERT INTO data_replicator_control.runtime(pipeline_id, action) VALUES ($1, 'Initialize')", db))
            {
                seed.Parameters.AddWithValue(pipeline);
                await seed.ExecuteNonQueryAsync(token);
            }

            // Require durability for each write even though the session defaults to off.
            // Reject the claim at COMMIT, after PostgreSQL has returned the claimed row.
            await Execute("""
                SET synchronous_commit = off;
                ALTER TABLE data_replicator_control.runtime ADD CONSTRAINT durable_writes
                    CHECK (current_setting('synchronous_commit') = 'on') NOT VALID;
                CREATE FUNCTION reject_claim() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'Rejected claim at commit'; END $$;
                CREATE CONSTRAINT TRIGGER reject_claim AFTER UPDATE ON data_replicator_control.runtime
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.dispatched)
                    EXECUTE FUNCTION reject_claim();
                """);
            var notices = new List<string>();
            db.Notice += (_, e) => notices.Add(e.Notice.MessageText);
            var failure = await Assert.ThrowsAsync<PostgresException>(() =>
                ClusterRuntime.PublishAsync(db, pipeline, node, view, false, token));
            Assert.Equal("Rejected claim at commit", failure.MessageText);
            await using var check = new NpgsqlCommand("""
                SELECT status IS NULL AND node_id IS NULL AND NOT dispatched AND action = 'Initialize'
                    AND current_setting('synchronous_commit') = 'off'
                FROM data_replicator_control.runtime
                """, db);
            Assert.Equal(true, await check.ExecuteScalarAsync(token));

            await Execute("DROP TRIGGER reject_claim ON data_replicator_control.runtime");
            Assert.Equal(PipelineAction.Initialize, await ClusterRuntime.PublishAsync(db, pipeline, node, view, false, token));
            Assert.Null(await ClusterRuntime.PublishAsync(db, pipeline, node, view, false, token));
            Assert.Equal("0x1", (await ClusterRuntime.ReadAsync(db, token))[pipeline].Checkpoint);
            await using var setting = new NpgsqlCommand("SHOW synchronous_commit", db);
            Assert.Equal("off", await setting.ExecuteScalarAsync(token));
            Assert.Empty(notices);
        });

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
            // Another idle status sample before the previous completion is recorded
            // must not dispatch the same destructive snapshot again.
            Assert.Null(await ClusterRuntime.PublishAsync(db, pipeline, node, view, false, token));
            Assert.True(await ClusterRuntime.QueueAsync(standby, other, PipelineAction.Pause, node, token));
            Assert.Equal(PipelineAction.Pause, await ClusterRuntime.PublishAsync(db, other, node, view, false, token));
            Assert.Equal("0x1", (await ClusterRuntime.ReadAsync(standby, token))[pipeline].Checkpoint);
            await db.CloseAsync();
            // CloseAsync can finish before PostgreSQL processes the disconnect
            // and releases the session lock. Poll as the standby worker does.
            using (var takeover = CancellationTokenSource.CreateLinkedTokenSource(token))
            {
                takeover.CancelAfter(TimeSpan.FromSeconds(5));
                while (!await ClusterRuntime.TryLeadAsync(standby, takeover.Token))
                    await Task.Delay(25, takeover.Token);
            }
            await ClusterRuntime.HeartbeatAsync(standby, token);
            await ClusterRuntime.RecoverAsync(standby, token);
            Assert.Null(await ClusterRuntime.PublishAsync(standby, pipeline, node, view, false, token));
            Assert.NotNull((await ClusterRuntime.ReadAsync(standby, token))[pipeline].ActionError);
            Assert.Equal(PipelineAction.Pause, await ClusterRuntime.PublishAsync(standby, other, node, view, false, token));
            Assert.Null(await ClusterRuntime.PublishAsync(standby, other, node, view, true, token));
            Assert.True(await ClusterRuntime.QueueAsync(standby, other, PipelineAction.Resume, node, token));

            // Bulk dispatch must preserve individual completion, busy and claim states.
            var fleet = Enumerable.Range(0, 512).Select(_ =>
                new ClusterRuntime.Update(Guid.NewGuid(), view, false)).ToList();
            var validating = fleet[10].Pipeline;
            Assert.True(await ClusterRuntime.QueueAsync(standby, validating, PipelineAction.Validate, node, token));
            fleet.Add(new(other, view with { PendingAction = PipelineAction.Pause }, false));
            var claims = await ClusterRuntime.PublishBatchAsync(standby, node, fleet, token);
            Assert.Equal(PipelineAction.Validate, Assert.Single(claims).Value);
            Assert.Equal(514, (await ClusterRuntime.ReadAsync(standby, token)).Count);
            fleet[10] = new(validating, view, true);
            fleet[^1] = new(other, view, false);
            claims = await ClusterRuntime.PublishBatchAsync(standby, node, fleet, token);
            Assert.Equal(PipelineAction.Resume, Assert.Single(claims).Value);
            Assert.Empty(await ClusterRuntime.PublishBatchAsync(standby, node, fleet, token));
            Assert.True(await ClusterRuntime.QueueAsync(standby, validating, PipelineAction.Initialize, node, token));
            // Even a stale completion must leave a new undispatched request intact.
            Assert.Empty(await ClusterRuntime.PublishBatchAsync(standby, node, fleet, token));
            fleet[10] = new(validating, view, false);
            claims = await ClusterRuntime.PublishBatchAsync(standby, node, fleet, token);
            Assert.Equal(PipelineAction.Initialize, Assert.Single(claims).Value);
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task PauseStaysPendingWhileTargetIsLockedThenRetriesBeforeStreaming() =>
        WithDatabase(async (db, connectionString, token) =>
        {
            var definition = new PipelineDefinition(Guid.NewGuid(), "pause", "source", "target", []);
            var options = Options.Create(new ReplicationOptions { Targets = new() { ["target"] = connectionString } });
            using var connections = new DatabaseConnections(options);
            var engine = new ReplicationEngine(connections, options, NullLogger<ReplicationEngine>.Instance);
            var target = new PostgresTarget(db, definition.Id);
            await target.EnsureStateAsync(token);
            Assert.True(await target.TryLockAsync(token));
            var run = new PipelineRun(definition);
            Assert.True(run.Queue(PipelineAction.Pause));
            await engine.RunAsync(definition, run, run.BeginAction(), token);
            run.CompleteAction();
            Assert.Equal(PipelineAction.Pause, run.View.PendingAction);
            Assert.False(run.Queue(PipelineAction.Initialize));
            Assert.False((await target.ReadStateAsync(null, false, token)).Paused);

            await target.UnlockAsync();
            Assert.False(run.HasPending); // No new action was submitted.
            var retry = run.BeginAction();
            Assert.Equal(PipelineAction.Pause, retry);
            await engine.RunAsync(definition, run, retry, token);
            run.CompleteAction();
            Assert.Null(run.View.PendingAction);
            Assert.Null(run.View.ActionError);
            Assert.True((await target.ReadStateAsync(null, false, token)).Paused);
            Assert.Null(run.BeginAction());
        });

    [Fact]
    public void RetryRequiresFreshTargetStateAndStopsForRejectedResume()
    {
        var run = new PipelineRun(new PipelineDefinition(Guid.NewGuid(), "resume", "source", "target", []));
        var prior = new PipelineState(null, null, false, null, null, null, null, null, []);
        run.SetState(prior);
        Assert.True(run.Queue(PipelineAction.Resume));
        Assert.Equal(PipelineAction.Resume, run.BeginAction());
        run.SetFailure(new TimeoutException(), false, true);
        run.CompleteAction();
        Assert.Equal(PipelineAction.Resume, run.View.PendingAction);
        Assert.Equal(PipelineAction.Resume, run.BeginAction());
        run.SetState(prior with { Paused = true, ReinitializeReason = "New snapshot required." });
        run.SetActionError("Initialize before resuming.");
        run.CompleteAction();
        Assert.Null(run.View.PendingAction);
        Assert.NotNull(run.View.ActionError);
        Assert.True(run.Queue(PipelineAction.Initialize));
        Assert.Equal(PipelineAction.Initialize, run.BeginAction());
        run.SetFailure(new TimeoutException(), false, true);
        run.CompleteAction();
        Assert.Null(run.BeginAction());
    }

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
            var quota = await Assert.ThrowsAsync<DistributorCapacityException>(() => PublishAsync(30));
            Assert.Equal(26, quota.RequiredBytes);
            Assert.Equal(1, quota.FittingRecords);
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

    internal static async Task WithDatabase(Func<NpgsqlConnection, string, CancellationToken, Task> test,
        int timeoutSeconds = 45)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(timeoutSeconds));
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
