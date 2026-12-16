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
    public async Task IncrementalChecksResumeFromCompositeKeysAndDetectDriftWithoutChangingTheTarget()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = timeout.Token;
        var name = "dr_" + Guid.NewGuid().ToString("N");
        var login = name + "_reader";
        var password = "Demo!" + Guid.NewGuid().ToString("N") + "8z";
        var sqlAdmin = new SqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_SQLSERVER"))
            { InitialCatalog = "master", Pooling = false };
        var pgAdmin = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"))
            { Database = "postgres", Pooling = false };
        var sourceAdmin = new SqlConnectionStringBuilder(sqlAdmin.ConnectionString) { InitialCatalog = name };
        var sourceReader = new SqlConnectionStringBuilder(sourceAdmin.ConnectionString)
            { UserID = login, Password = password, IntegratedSecurity = false };
        var pgBuilder = new NpgsqlConnectionStringBuilder(pgAdmin.ConnectionString) { Database = name };

        await using var sql = new SqlConnection(sqlAdmin.ConnectionString);
        await using var pg = new NpgsqlConnection(pgAdmin.ConnectionString);
        await sql.OpenAsync(token);
        await pg.OpenAsync(token);
        await ExecuteAsync(sql, $"CREATE DATABASE {Identifiers.Sql(name)} COLLATE Latin1_General_100_CI_AS_SC_UTF8", token);
        try
        {
            await ExecuteAsync(sql, $"CREATE LOGIN {Identifiers.Sql(login)} WITH PASSWORD = '{password}'", token);
            await ExecuteAsync(sql, $"ALTER DATABASE {Identifiers.Sql(name)} SET ALLOW_SNAPSHOT_ISOLATION ON", token);
            await ExecuteAsync(pg, $"CREATE DATABASE {Identifiers.Pg(name)}", token);
            try
            {
                await using var source = new SqlConnection(sourceAdmin.ConnectionString);
                await using var destination = new NpgsqlConnection(pgBuilder.ConnectionString);
                await source.OpenAsync(token);
                await destination.OpenAsync(token);
                await ExecuteAsync(source, "EXEC sys.sp_cdc_enable_db", token);
                await ExecuteAsync(source, """
                    CREATE TABLE dbo.Parent (
                        Id int NOT NULL, Tenant varchar(40) COLLATE Latin1_General_100_BIN2_UTF8 NOT NULL,
                        Category tinyint NOT NULL DEFAULT 1,
                        Tag uniqueidentifier NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001',
                        Label nvarchar(max) NULL, PRIMARY KEY (Tenant, Tag, Id, Category));
                    CREATE TABLE dbo.Child (Id int NOT NULL PRIMARY KEY);
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Parent',
                        @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Child',
                        @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
                    INSERT INTO dbo.Parent(Id,Tenant,Label) VALUES
                        (1,N'private-key-λ',NULL), (2,N'private-key-λ',N'two'), (3,N'private-key-λ',N'three'),
                        (8,N'hidden-key-λ',N'static');
                    """, token);
                await PrepareReadOnlyFixtureAsync(source, login, sourceReader.ConnectionString, token);
                await using var workload = new BackgroundWorkload(sourceAdmin.ConnectionString, token);
                await ExecuteAsync(destination, """
                    CREATE TABLE parent (id integer, tenant text, tag uuid, label text, category smallint, PRIMARY KEY (tenant,tag,id,category));
                    """, token);
                var options = Options.Create(new ReplicationOptions
                {
                    MarkerTimeoutSeconds = 60, ReconciliationMinutes = 1, ReconciliationRows = 2,
                    Sources = new() { ["Source"] = sourceReader.ConnectionString },
                    Targets = new() { ["Target"] = pgBuilder.ConnectionString }
                });
                using var connections = new DatabaseConnections(options);
                var engine = new ReplicationEngine(connections, options, NullLogger<ReplicationEngine>.Instance);
                var definition = new PipelineDefinition(Guid.NewGuid(), "Checks", "Source", "Target", [
                    new TableMapping("dbo_Parent", "public", "parent",
                        [new("Id", "id"), new("Label", "label"), new("Tenant", "tenant"), new("Tag", "tag"), new("Category", "category")])
                ]);
                var run = new PipelineRun(definition);
                await engine.RunAsync(definition, run, PipelineAction.Initialize, token);
                Assert.True(run.View.Phase == PipelinePhase.Streaming, run.View.Error);
                await ExecuteAsync(destination, """
                    UPDATE parent SET label='wrong' WHERE id=3;
                    DELETE FROM parent WHERE id=2;
                    INSERT INTO parent SELECT 9, tenant, tag, 'unexpected', -1 FROM parent WHERE id=1;
                    """, token);

                async Task<ReconciliationStatus> CheckAsync(bool changeAfterFence = false, int rows = 2)
                {
                    // A new engine for each page simulates restart. Only the
                    // regular apply loop advances the target checkpoint.
                    var checker = new ReplicationEngine(connections,
                        Options.Create(options.Value with { ReconciliationRows = rows }), NullLogger<ReplicationEngine>.Instance);
                    var check = checker.ReconcileAsync(definition, token);
                    if (changeAfterFence)
                    {
                        // Wait for the reader snapshot, then move a key into
                        // a different UUID order and update a sampled value.
                        // Withhold apply until CDC contains both changes.
                        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
                        deadline.CancelAfter(TimeSpan.FromSeconds(45));
                        await using var active = new SqlCommand("""
                            SELECT COUNT(*) FROM sys.dm_tran_active_snapshot_database_transactions t
                            JOIN sys.dm_exec_sessions s ON t.session_id=s.session_id
                            WHERE s.login_name=@login AND s.database_id=DB_ID() AND t.is_snapshot=1
                            """, source);
                        active.Parameters.AddWithValue("@login", login);
                        while (await active.ExecuteScalarAsync(deadline.Token) is 0)
                        {
                            if (check.IsCompleted) await check;
                            await Task.Delay(30, deadline.Token);
                        }
                        await ExecuteAsync(source, """
                            BEGIN TRANSACTION;
                            UPDATE dbo.Parent SET Label=N'committed' WHERE Id=3;
                            UPDATE dbo.Parent SET Tag='10000000-0000-0000-0000-000000000000' WHERE Id=1;
                            COMMIT;
                            """, token);
                        await using var captured = new SqlCommand("""
                            SELECT count(*) FROM cdc.dbo_Parent_CT WHERE Id=3 AND Label=N'committed'
                            """, source);
                        while (await captured.ExecuteScalarAsync(deadline.Token) is 0)
                            await Task.Delay(100, deadline.Token);
                    }
                    while (!check.IsCompleted)
                    {
                        await engine.RunAsync(definition, run, null, token);
                        Assert.True(run.View.Phase == PipelinePhase.Streaming, run.View.Error);
                        await Task.Delay(150, token);
                    }
                    return Assert.IsType<ReconciliationStatus>(await check);
                }

                Assert.Equal(1, (await CheckAsync()).OpenTables);
                var (open, reports) = await ReconciliationStore.HistoryAsync(destination, definition.Id, token);
                Assert.Equal("public.parent", Assert.Single(open));
                var first = Assert.Single(reports);
                Assert.Equal(3, first.Keys);
                Assert.Equal(1, first.Missing);
                Assert.Equal(1, first.Extra);
                Assert.Equal(1, first.Changed);
                Assert.False(first.Complete);
                Assert.DoesNotContain("private-key", System.Text.Json.JsonSerializer.Serialize(reports));

                await engine.RunAsync(definition, run, PipelineAction.Pause, token);
                Assert.Null(await engine.ReconcileAsync(definition, token));
                Assert.Equal("wrong", await ScalarAsync(destination, "SELECT label FROM parent WHERE id=3", token));
                Assert.Equal(1L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id=9", token));
                Assert.Equal(0L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id=2", token));
                await engine.RunAsync(definition, run, PipelineAction.Resume, token);
                Assert.Equal(1, (await CheckAsync()).OpenTables);
                var (_, second) = await ReconciliationStore.HistoryAsync(destination, definition.Id, token);
                Assert.True(second[0].Complete);
                Assert.True(second[0].Matches);
                Assert.Equal(2, second[0].Keys);

                await ExecuteAsync(destination, """
                    UPDATE parent SET label='three' WHERE id=3;
                    DELETE FROM parent WHERE id=9;
                    INSERT INTO parent SELECT 2, tenant, tag, 'two', 1 FROM parent WHERE id=1;
                    """, token);
                Assert.Equal(1, (await CheckAsync(changeAfterFence: true)).OpenTables);
                Assert.Equal("committed", await ScalarAsync(destination, "SELECT label FROM parent WHERE id=3", token));
                Assert.Equal(0, (await CheckAsync()).OpenTables);
                var (remaining, history) = await ReconciliationStore.HistoryAsync(destination, definition.Id, token);
                Assert.Empty(remaining);
                Assert.Equal(4, history.Length);
                Assert.Equal(2, history[0].Pass);
                Assert.Equal(3, history[1].Keys);
                Assert.Equal(3, history[0].Keys);
                Assert.True(history[0].Complete);
                Assert.All(history.Take(2), r => Assert.True(r.Matches));
                // Four key columns allow 250 keys per side in one SQL
                // batch. Include a partial final batch and divergent order.
                await ExecuteAsync(source, """
                    INSERT INTO dbo.Parent(Id,Tenant,Label)
                    SELECT value + 10,N'private-key-λ',N'batched' FROM GENERATE_SERIES(1, 512);
                    """, token);
                await WaitForCaptureAsync(source, 522, token);
                Assert.Equal(0, (await CheckAsync(rows: 100000)).OpenTables);
                var (_, final) = await ReconciliationStore.HistoryAsync(destination, definition.Id, token);
                Assert.True(final[0].Matches);
                Assert.Equal(516, final[0].Keys);
                Assert.True(final[0].Complete);
                var state = await new PostgresTarget(destination, definition.Id).ReadStateAsync(null, false, token);
                Assert.Null(state.ValidatedAt);
                await AssertNoSourceMarkersAsync(source, token);
            }
            finally
            {
                await ExecuteAsync(pg, $"DROP DATABASE {Identifiers.Pg(name)} WITH (FORCE)", CancellationToken.None);
            }
        }
        finally
        {
            await ExecuteAsync(sql, $"ALTER DATABASE {Identifiers.Sql(name)} SET SINGLE_USER WITH ROLLBACK IMMEDIATE", CancellationToken.None);
            await ExecuteAsync(sql, $"DROP DATABASE {Identifiers.Sql(name)}", CancellationToken.None);
            await ExecuteAsync(sql,
                $"IF EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'{login}') DROP LOGIN {Identifiers.Sql(login)}",
                CancellationToken.None);
        }
    }
}
