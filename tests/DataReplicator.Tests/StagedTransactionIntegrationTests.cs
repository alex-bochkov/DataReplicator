using DataReplicator.Replication;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Tests;

public sealed partial class ReplicationIntegrationTests
{
    [Fact(Skip = "Requires disposable SQL Server and PostgreSQL.", SkipUnless = nameof(DatabasesConfigured))]
    public Task StagedCrossTableCommitSurvivesRollbackCorruptionAndRestart() =>
        WithSharedStreamDatabasesAsync(ExerciseStagingAsync);

    private static async Task ExerciseStagingAsync(string sql, string login, string readerConnection,
        string distributor, string first, string second, CancellationToken token)
    {
        await using var source = new SqlConnection(sql);
        await using var queue = new NpgsqlConnection(distributor);
        await using var a = new NpgsqlConnection(first);
        await using var b = new NpgsqlConnection(second);
        await source.OpenAsync(token);
        await queue.OpenAsync(token);
        await ExecuteAsync(source, "EXEC sys.sp_cdc_enable_db", token);
        await ExecuteAsync(source, """
            CREATE TABLE dbo.Parent (Id int NOT NULL PRIMARY KEY, Label nvarchar(80) NULL);
            CREATE TABLE dbo.Child (Id int NOT NULL PRIMARY KEY, ParentId int NOT NULL REFERENCES dbo.Parent(Id));
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Parent',
                @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Child',
                @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
            INSERT INTO dbo.Parent VALUES (1, N'initial');
            """, token);
        await PrepareReadOnlyFixtureAsync(source, login, readerConnection, token);
        await using var workload = new BackgroundWorkload(sql, token);
        foreach (var target in new[] { a, b })
        {
            await target.OpenAsync(token);
            await ExecuteAsync(target, """
                CREATE TABLE parent (id integer PRIMARY KEY, label text);
                CREATE TABLE child (id integer PRIMARY KEY, parent_id integer NOT NULL REFERENCES parent(id));
                """, token);
        }

        var options = Options.Create(new ReplicationOptions
        {
            WindowRows = 500, WindowMiB = 1, MarkerTimeoutSeconds = 90, RetentionHours = 0,
            Sources = new() { ["sql"] = readerConnection },
            Distributors = new() { ["queue"] = distributor },
            Targets = new() { ["A"] = first, ["B"] = second }
        });
        var distributed = new PipelineDefinition(Guid.NewGuid(), "Distributed", "sql", "A", [
            new("dbo_Child", "public", "child", [new("Id", "id"), new("ParentId", "parent_id")]),
            new("dbo_Parent", "public", "parent", [new("Id", "id"), new("Label", "label")])
        ], Distributor: "queue");
        var direct = distributed with { Id = Guid.NewGuid(), Name = "Direct", Target = "B", Distributor = null };

        async Task<PipelineView> DrainAsync(PipelineDefinition pipeline, PipelineAction? action = null)
        {
            using var connections = new DatabaseConnections(options);
            var engine = new ReplicationEngine(connections, options, NullLogger<ReplicationEngine>.Instance);
            var run = new PipelineRun(pipeline);
            while (await engine.RunAsync(pipeline, run, action, token)) action = null;
            return run.View;
        }

        foreach (var pipeline in new[] { distributed, direct })
        {
            var view = await DrainAsync(pipeline, PipelineAction.Initialize);
            Assert.True(view.Phase == PipelinePhase.Streaming, view.ActionError ?? view.Error);
        }
        using var publisherConnections = new DatabaseConnections(options);
        var publisher = new ReplicationEngine(publisherConnections, options, NullLogger<ReplicationEngine>.Instance);
        var publishing = new PipelineRun(distributed);
        async Task CaptureAsync()
        {
            while (await publisher.CaptureAsync(distributed, publishing, token)) { }
        }

        await ExecuteAsync(source, """
            BEGIN TRANSACTION;
            INSERT INTO dbo.Parent
                SELECT TOP (26000) 1 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), REPLICATE(N'x',80)
                FROM sys.all_objects a CROSS JOIN sys.all_objects b;
            INSERT INTO dbo.Child VALUES (2,26001);
            UPDATE dbo.Parent SET Label=N'committed' WHERE Id = 26001;
            COMMIT;
            """, token);
        await WaitForCaptureAsync(source, 26001, token);
        await using var query = new SqlCommand("SELECT __$start_lsn FROM cdc.dbo_Parent_CT WHERE Id=26001 AND __$operation=2", source);
        var commit = new Lsn((byte[])(await query.ExecuteScalarAsync(token))!);
        var store = new PostgresDistributor(queue, distributed);

        // Kill publication at its manifest. The earlier chunks cannot escape.
        const string schema = "data_replicator_distributor";
        const string chunks = schema + ".transaction_chunks";
        await ExecuteAsync(queue, $"""
            CREATE FUNCTION reject_manifest() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Injected failure'; END; $$;
            CREATE TRIGGER reject_publish BEFORE INSERT ON {schema}.transactions
            FOR EACH ROW WHEN (NEW.payload_binary IS NULL) EXECUTE FUNCTION reject_manifest();
            """, token);
        await Assert.ThrowsAsync<PostgresException>(CaptureAsync);
        Assert.True((await store.ReadAsync(token))!.Captured.Lsn < commit);
        Assert.Equal(0L, await ScalarAsync(queue, $"SELECT count(*) FROM {chunks}", token));
        await ExecuteAsync(queue, $"DROP TRIGGER reject_publish ON {schema}.transactions", token);
        await CaptureAsync();
        Assert.True((long)(await ScalarAsync(queue, $"SELECT count(*) FROM {chunks}", token))! >= 3);
        Assert.Equal(1L, await ScalarAsync(queue, $"SELECT count(*) FROM {schema}.transactions WHERE payload_binary IS NULL", token));
        Assert.Equal(true, await ScalarAsync(queue, $"""
            SELECT payload_bytes = (SELECT sum(octet_length(chunk_data)) FROM {chunks})
            FROM {schema}.transactions WHERE payload_binary IS NULL
            """, token));

        // Damage a middle chunk without altering its length. No earlier batch
        // or independent commit from this source transaction may appear.
        await ExecuteAsync(queue, $"""
            CREATE TEMP TABLE saved AS SELECT * FROM {chunks} WHERE chunk_index=1;
            UPDATE {chunks} SET chunk_data=set_byte(chunk_data,0,get_byte(chunk_data,0) # 1) WHERE chunk_index=1;
            """, token);
        var corrupt = await DrainAsync(distributed);
        Assert.Equal(commit.ToString(), corrupt.FailedLsn);
        Assert.Equal(1L, await ScalarAsync(a, "SELECT count(*) FROM parent", token));
        Assert.True((await store.ReadAsync(token))!.Acknowledged < commit);
        await ExecuteAsync(queue, $"DELETE FROM {chunks} WHERE chunk_index=1", token);
        Assert.Equal(commit.ToString(), (await DrainAsync(distributed)).FailedLsn);
        await ExecuteAsync(queue, $"INSERT INTO {chunks} SELECT * FROM saved", token);

        // Insert a conflicting row at the end of 26,000 successful changes.
        foreach (var (target, pipeline) in new[] { (a, distributed), (b, direct) })
        {
            await ExecuteAsync(target, "INSERT INTO child VALUES (2,1)", token);
            var conflict = await DrainAsync(pipeline);
            Assert.Equal(commit.ToString(), conflict.FailedLsn);
            Assert.Equal(1L, await ScalarAsync(target, "SELECT count(*) FROM parent", token));
            var state = new PostgresTarget(target, pipeline.Id);
            Assert.True((await state.ReadStateAsync(null, false, token)).Checkpoint!.Lsn < commit);
            await ExecuteAsync(target, "DELETE FROM child WHERE id=2", token);
            var healthy = await DrainAsync(pipeline);
            Assert.True(healthy.Phase == PipelinePhase.Streaming, healthy.Error);
            Assert.True((await state.ReadStateAsync(null, false, token)).Checkpoint!.Lsn >= commit);
            Assert.Equal(26001L, await ScalarAsync(target, "SELECT count(*) FROM parent", token));
            Assert.Equal(1L, await ScalarAsync(target, """
                SELECT count(*) FROM child c JOIN parent p ON p.id=c.parent_id
                WHERE c.id=2 AND p.id=26001 AND p.label='committed'
                """, token));
        }
        await CaptureAsync();
        Assert.Equal(0L, await ScalarAsync(queue, $"SELECT count(*) FROM {chunks}", token));
        await AssertNoSourceMarkersAsync(source, token);
    }
}
