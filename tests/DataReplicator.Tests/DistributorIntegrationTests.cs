using DataReplicator.Replication;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Tests;

public sealed partial class ReplicationIntegrationTests
{
    [Fact(Skip = "Set DR_TEST_SQLSERVER and DR_TEST_POSTGRES to disposable database servers.",
        SkipUnless = nameof(DatabasesConfigured))]
    public Task DistributorSurvivesInterruptedCommitsAndIsolatesTwoSubscribers() =>
        WithSharedStreamDatabasesAsync(ExerciseSharedStreamAsync);

    private static async Task WithSharedStreamDatabasesAsync(
        Func<string, string, string, string, string, string, CancellationToken, Task> exercise)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        var token = timeout.Token;
        var name = "dr_" + Guid.NewGuid().ToString("N");
        var login = name + "_reader";
        var password = "Demo!" + Guid.NewGuid().ToString("N") + "8z";
        var sqlAdmin = new SqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_SQLSERVER"))
            { InitialCatalog = "master", Pooling = false };
        var pgAdmin = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"))
            { Database = "postgres", Pooling = false };
        await using var sql = new SqlConnection(sqlAdmin.ConnectionString);
        await using var pg = new NpgsqlConnection(pgAdmin.ConnectionString);
        await sql.OpenAsync(token);
        await pg.OpenAsync(token);

        var databases = new[] { name + "_queue", name + "_first", name + "_second" };
        await ExecuteAsync(sql, $"CREATE DATABASE {Identifiers.Sql(name)}", token);
        try
        {
            await ExecuteAsync(sql, $"CREATE LOGIN {Identifiers.Sql(login)} WITH PASSWORD = '{password}'", token);
            await ExecuteAsync(sql, $"ALTER DATABASE {Identifiers.Sql(name)} SET ALLOW_SNAPSHOT_ISOLATION ON", token);
            foreach (var database in databases)
            {
                await ExecuteAsync(pg, $"CREATE DATABASE {Identifiers.Pg(database)}", token);
            }

            var source = new SqlConnectionStringBuilder(sqlAdmin.ConnectionString) { InitialCatalog = name };
            var reader = new SqlConnectionStringBuilder(source.ConnectionString)
                { UserID = login, Password = password, IntegratedSecurity = false };
            string Postgres(string db) => new NpgsqlConnectionStringBuilder(pgAdmin.ConnectionString)
                { Database = db }.ConnectionString;
            await exercise(source.ConnectionString, login, reader.ConnectionString, Postgres(databases[0]),
                Postgres(databases[1]), Postgres(databases[2]), token);
        }
        finally
        {
            await ExecuteAsync(sql, $"ALTER DATABASE {Identifiers.Sql(name)} SET SINGLE_USER WITH ROLLBACK IMMEDIATE", CancellationToken.None);
            await ExecuteAsync(sql, $"DROP DATABASE {Identifiers.Sql(name)}", CancellationToken.None);
            await ExecuteAsync(sql,
                $"IF EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'{login}') DROP LOGIN {Identifiers.Sql(login)}",
                CancellationToken.None);
            foreach (var database in databases)
            {
                await ExecuteAsync(pg, $"DROP DATABASE IF EXISTS {Identifiers.Pg(database)} WITH (FORCE)", CancellationToken.None);
            }
        }
    }

    private static async Task ExerciseSharedStreamAsync(
        string sql, string login, string readerConnection, string distributor,
        string first, string second, CancellationToken token)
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
        await a.OpenAsync(token);
        await b.OpenAsync(token);
        // A has DBA-managed tables. B must bootstrap both tables from the shared projection.
        await ExecuteAsync(a, """
            CREATE TABLE parent (id integer PRIMARY KEY, label text);
            CREATE TABLE child (id integer PRIMARY KEY, parent_id integer NOT NULL REFERENCES parent(id));
            """, token);

        // A publisher has no target connection strings. A subscriber has no SQL Server connection string.
        IOptions<ReplicationOptions> Settings(bool publish, bool subscribe) => Options.Create(new ReplicationOptions
        {
            MarkerTimeoutSeconds = 90,
            RetentionHours = 0,
            Sources = publish ? new() { ["sql"] = readerConnection } : new(),
            Distributors = new() { ["queue"] = distributor },
            Targets = subscribe ? new() { ["A"] = first, ["B"] = second } : new()
        });
        var p = new PipelineDefinition(Guid.NewGuid(), "First", "sql", "A", [
            new("dbo_Parent", "public", "parent", [new("Id", "id"), new("Label", "label")]),
            new("dbo_Child", "public", "child", [new("Id", "id"), new("ParentId", "parent_id")])
        ], Distributor: "queue");
        var q = p with { Id = Guid.NewGuid(), Name = "Second", Target = "B", StreamId = p.Id };
        var both = Settings(true, true);
        using (var initialConnections = new DatabaseConnections(both))
        {
            var initial = new ReplicationEngine(initialConnections, both, NullLogger<ReplicationEngine>.Instance);
            foreach (var pipeline in new[] { p, q })
            {
                var run = new PipelineRun(pipeline);
                await initial.CheckDefinitionAsync(pipeline, token);
                if (pipeline == q)
                    Assert.Equal(true, await ScalarAsync(b, """
                        SELECT to_regclass('public.parent') IS NULL AND to_regclass('public.child') IS NULL
                        """, token));
                await initial.RunAsync(pipeline, run, PipelineAction.Initialize, token);
                Assert.True(run.View.Phase == PipelinePhase.Streaming, run.View.ActionError ?? run.View.Error);
            }
            Assert.Equal("initial", await ScalarAsync(b, "SELECT label FROM parent WHERE id = 1", token));
            var child = await new PostgresTarget(b, q.Id).InspectAsync(q.Tables[1], null, token);
            Assert.Equal("id", Assert.Single(child.Key));
            Assert.True(Assert.Single(child.Columns, c => c.Name == "parent_id").NotNull);
            await initial.RunAsync(q, new PipelineRun(q), PipelineAction.Pause, token);
        }
        const string schema = "data_replicator_distributor";
        Assert.Equal(1L, await ScalarAsync(queue, $"SELECT count(*) FROM {schema}.streams", token));
        Assert.Equal(2L, await ScalarAsync(queue, $"SELECT count(*) FROM {schema}.consumers WHERE enabled", token));

        Assert.Equal(2L, await ScalarAsync(queue, $"""
            SELECT count(DISTINCT consumer_id) FROM {schema}.markers
            WHERE stream_id = '{p.Id}' AND kind = 'snapshot'
                AND consumer_id IN ('{p.Id}', '{q.Id}') AND upper_lsn > lower_lsn
            """, token));

        var publish = Settings(true, false);
        using var publisherConnections = new DatabaseConnections(publish);
        var publisher = new ReplicationEngine(publisherConnections, publish, NullLogger<ReplicationEngine>.Instance);
        var publishing = new PipelineRun(p);
        async Task CaptureAsync()
        {
            while (await publisher.CaptureAsync(p, publishing, token)) { }
        }
        var subscribe = Settings(false, true);
        async Task<PipelineView> ApplyAsync(PipelineDefinition pipeline, PipelineAction? action = null)
        {
            // Recreate process-local state for each attempt to exercise recovery from durable checkpoints.
            using var connections = new DatabaseConnections(subscribe);
            var engine = new ReplicationEngine(connections, subscribe, NullLogger<ReplicationEngine>.Instance);
            var run = new PipelineRun(pipeline);
            while (await engine.RunAsync(pipeline, run, action, token))
            {
                action = null;
            }
            return run.View;
        }
        async Task<Lsn> LsnAsync(NpgsqlConnection connection, string query) =>
            new(Assert.IsType<byte[]>(await ScalarAsync(connection, query, token)));
        async Task<Lsn> CommitAsync(int id)
        {
            await ExecuteAsync(source, $"""
                BEGIN TRANSACTION;
                INSERT INTO dbo.Parent VALUES ({id}, N'new');
                INSERT INTO dbo.Child VALUES ({id}, {id});
                UPDATE dbo.Parent SET Label = N'committed' WHERE Id = {id};
                COMMIT;
                """, token);
            await WaitForCaptureAsync(source, id, token);
            await using var command = new SqlCommand(
                "SELECT __$start_lsn FROM cdc.dbo_Parent_CT WHERE Id = @id AND __$operation = 2", source);
            command.Parameters.AddWithValue("id", id);
            return new Lsn(Assert.IsType<byte[]>(await command.ExecuteScalarAsync(token)));
        }

        await CaptureAsync();
        var before = await LsnAsync(queue, $"SELECT captured_lsn FROM {schema}.streams");
        var commit = await CommitAsync(2);
        var commitSql = $"decode('{Convert.ToHexString(commit.ToArray())}', 'hex')";
        var stored = $"SELECT count(*) FROM {schema}.transactions WHERE commit_lsn = {commitSql}";
        // Both subscribers compete for the same publisher lock. Losing it cannot advance capture.
        await using (var owner = await queue.BeginTransactionAsync(token))
        {
            Assert.True(await new PostgresDistributor(queue, q).LockAsync(false, token));
            Assert.False(await publisher.CaptureAsync(p, publishing, token));
            Assert.Equal(before, await LsnAsync(queue, $"SELECT captured_lsn FROM {schema}.streams"));
            await owner.RollbackAsync(token);
        }

        // Interrupt the capture transaction after writing the changes but before its checkpoint can commit.
        await ExecuteAsync(queue, $"""
            CREATE FUNCTION reject_progress() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Injected failure'; END; $$;
            CREATE TRIGGER reject_publish BEFORE UPDATE ON {schema}.streams
            FOR EACH ROW WHEN (NEW.captured_lsn >= {commitSql}) EXECUTE FUNCTION reject_progress();
            """, token);
        await Assert.ThrowsAsync<PostgresException>(CaptureAsync);
        Assert.Equal(before, await LsnAsync(queue, $"SELECT captured_lsn FROM {schema}.streams"));
        Assert.Equal(0L, await ScalarAsync(queue, stored, token));
        await ExecuteAsync(queue, $"DROP TRIGGER reject_publish ON {schema}.streams", token);
        await CaptureAsync();
        await CaptureAsync();
        Assert.Equal(1L, await ScalarAsync(queue, stored, token));

        // Only one apply session can write. Closing its physical connection releases the lock.
        await using (var primary = new NpgsqlConnection(first))
        {
            await primary.OpenAsync(token);
            Assert.True(await new PostgresTarget(primary, p.Id).TryLockAsync(token));
            Assert.Equal(PipelinePhase.Waiting, (await ApplyAsync(p)).Phase);
            Assert.Equal(0L, await ScalarAsync(a, "SELECT count(*) FROM parent WHERE id = 2", token));
        }

        await SaveSubscriberBackupAsync(a, token);
        // A target commit survives loss of its separate distributor acknowledgement.
        await ExecuteAsync(queue, $"""
            CREATE TRIGGER reject_ack BEFORE INSERT OR UPDATE ON {schema}.consumers
            FOR EACH ROW WHEN (NEW.applied_lsn >= {commitSql}) EXECUTE FUNCTION reject_progress();
            """, token);
        await ApplyAsync(p);
        const string applied = "SELECT applied_lsn FROM data_replicator.pipeline_state";
        const string joined = """
            SELECT count(*) FROM parent p JOIN child c ON p.id = c.parent_id
            WHERE p.id = 2 AND c.id = 2 AND p.label = 'committed'
            """;
        var acknowledged = $"SELECT applied_lsn FROM {schema}.consumers WHERE consumer_id = '{p.Id}'";
        Assert.True(await LsnAsync(a, applied) >= commit);
        Assert.True(await LsnAsync(queue, acknowledged) < commit);
        Assert.Equal(1L, await ScalarAsync(a, joined, token));
        await ExecuteAsync(queue, $"DROP TRIGGER reject_ack ON {schema}.consumers", token);
        var recovered = await ApplyAsync(p);
        Assert.True(recovered.Phase == PipelinePhase.Streaming, recovered.Error);
        Assert.Equal(await LsnAsync(a, applied), await LsnAsync(queue, acknowledged));
        Assert.Equal(1L, await ScalarAsync(a, joined, token));

        await VerifyRestoredSubscriberAsync(both, a, queue, p, commit, token);

        // A paused B still pins the transaction. A conflict in the second table rolls back the first table too.
        Assert.Equal(PipelinePhase.Paused, (await ApplyAsync(q)).Phase);
        await CaptureAsync();
        Assert.Equal(1L, await ScalarAsync(queue, stored, token));
        await ExecuteAsync(b, "INSERT INTO child VALUES (2, 1)", token);
        var conflict = await ApplyAsync(q, PipelineAction.Resume);
        Assert.Equal(PipelinePhase.Retrying, conflict.Phase);
        Assert.Equal(0L, await ScalarAsync(b, "SELECT count(*) FROM parent WHERE id = 2", token));
        Assert.True(await LsnAsync(b, applied) < commit);
        await ExecuteAsync(b, "DELETE FROM child WHERE id = 2", token);
        Assert.Equal(PipelinePhase.Streaming, (await ApplyAsync(q)).Phase);
        Assert.Equal(1L, await ScalarAsync(b, joined, token));

        // Validation must use a fresh interval recorded in the distributor only.
        using (var connections = new DatabaseConnections(both))
        {
            var engine = new ReplicationEngine(connections, both, NullLogger<ReplicationEngine>.Instance);
            var run = new PipelineRun(p);
            await engine.RunAsync(p, run, PipelineAction.Validate, token);
            var validated = await new PostgresTarget(a, p.Id).ReadStateAsync(null, false, token);
            Assert.True(validated.Validation.Count == 2, run.View.ActionError ?? run.View.Error);
            Assert.All(validated.Validation, result => Assert.True(result.Matches, result.Table));
            Assert.Equal(1L, await ScalarAsync(queue, $"""
                SELECT count(*) FROM {schema}.markers
                WHERE stream_id = '{p.Id}' AND consumer_id = '{p.Id}' AND kind = 'validation'
                    AND upper_lsn > lower_lsn AND upper_lsn = decode('{Convert.ToHexString(validated.Checkpoint!.Lsn.ToArray())}', 'hex')
                """, token));
        }

        // Corruption must fail closed, even if a later valid commit is waiting.
        var corrupt = await CommitAsync(3);
        await CommitAsync(4);
        await CaptureAsync();
        // With both consumers past the first transaction, immediate retention can now reclaim it.
        Assert.Equal(0L, await ScalarAsync(queue, stored, token));
        var damaged = $"commit_lsn = decode('{Convert.ToHexString(corrupt.ToArray())}', 'hex')";
        await ExecuteAsync(queue, $"""
            UPDATE {schema}.transactions SET payload_sha256 = decode(repeat('00', 32), 'hex') WHERE {damaged}
            """, token);
        var failed = await ApplyAsync(p);
        await VerifyDamagedReplayBlockedAsync(both, p, token);
        Assert.True(failed.Phase is PipelinePhase.Retrying or PipelinePhase.ReinitializationRequired);
        Assert.True(await LsnAsync(a, applied) < corrupt);
        Assert.Equal(0L, await ScalarAsync(a, "SELECT count(*) FROM parent WHERE id IN (3, 4)", token));

        // Deletion of a complete envelope must be caught by the next envelope's predecessor.
        await ExecuteAsync(queue, $"DELETE FROM {schema}.transactions WHERE {damaged}", token);
        var gap = await ApplyAsync(q);
        Assert.True(gap.Phase is PipelinePhase.Retrying or PipelinePhase.ReinitializationRequired);
        Assert.True(await LsnAsync(b, applied) < corrupt);
        Assert.Equal(0L, await ScalarAsync(b, "SELECT count(*) FROM parent WHERE id IN (3, 4)", token));
        await VerifyBackpressureAsync(source, queue, p, publish.Value, token);
        await VerifySchemaReviewAsync(source, queue, p, publisher, publishing, token);
        await AssertNoSourceMarkersAsync(source, token);

        // A previously acknowledged destination cannot silently revert to an
        // uninitialized pipeline when its local checkpoint metadata disappears.
        var priorAck = await LsnAsync(queue, acknowledged);
        await ExecuteAsync(a, "DROP SCHEMA data_replicator CASCADE", token);
        var missing = await ApplyAsync(p);
        Assert.Equal(PipelinePhase.ReinitializationRequired, missing.Phase);
        Assert.Equal(priorAck, await LsnAsync(queue, acknowledged));
        Assert.Equal(1L, await ScalarAsync(a, joined, token));
    }
}
