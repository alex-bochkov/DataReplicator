using DataReplicator.Replication;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Tests;

public sealed partial class ReplicationIntegrationTests
{
    public static bool DatabasesConfigured =>
        !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("DR_TEST_SQLSERVER"))
        && !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"));

    [Fact(Skip = "Set DR_TEST_SQLSERVER and DR_TEST_POSTGRES to disposable database servers.",
        SkipUnless = nameof(DatabasesConfigured))]
    public async Task SnapshotCdcRollbackRecoveryAndRetentionAreConsistent()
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
        await ExecuteAsync(sql, $"CREATE DATABASE {Identifiers.Sql(name)}", token);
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
                var setup = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "sql-server-marker.sql"), token);
                await ExecuteAsync(source, setup, token);
                await ExecuteAsync(source, $"""
                    CREATE TABLE dbo.Parent (Id int NOT NULL PRIMARY KEY, Label nvarchar(80) NULL);
                    CREATE TABLE dbo.Child (Id bigint NOT NULL PRIMARY KEY, ParentId int NOT NULL REFERENCES dbo.Parent(Id),
                        Payload varbinary(max) NULL, CreatedAt datetime2(6) NULL, Total decimal(16,4) NULL);
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Parent',
                        @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Child',
                        @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
                    CREATE USER {Identifiers.Sql(login)} FOR LOGIN {Identifiers.Sql(login)};
                    ALTER ROLE [data_replicator_cdc_reader] ADD MEMBER {Identifiers.Sql(login)};
                    GRANT SELECT ON OBJECT::dbo.Parent TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::dbo.Child TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::cdc.dbo_Parent_CT TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::cdc.dbo_Child_CT TO [data_replicator_cdc_reader];
                    INSERT INTO dbo.Parent VALUES (1, N'initial'), (2, N'key update');
                    INSERT INTO dbo.Child VALUES (1, 1, 0x010203, '2026-12-01T13:14:15.123456', 100.1250);
                    """, token);
                await ExecuteAsync(destination, """
                    CREATE TABLE parent (id integer PRIMARY KEY, label text);
                    CREATE TABLE child (id bigint PRIMARY KEY, parent_id integer NOT NULL REFERENCES parent(id),
                        payload bytea, created_at timestamp, total numeric(16,4));
                    INSERT INTO parent VALUES (900, 'replaced during publish');
                    """, token);

                var options = Options.Create(new ReplicationOptions
                {
                    MarkerTimeoutSeconds = 60,
                    Sources = new() { ["Source"] = sourceReader.ConnectionString },
                    Targets = new() { ["Target"] = pgBuilder.ConnectionString }
                });
                using var connections = new DatabaseConnections(options);
                var engine = new ReplicationEngine(connections, options, NullLogger<ReplicationEngine>.Instance);
                var definition = new PipelineDefinition(Guid.NewGuid(), "Integration", "Source", "Target", [
                    // Child first verifies bootstrap's foreign key dependency ordering.
                    new TableMapping("dbo_Child", "public", "child",
                        [new("Id", "id"), new("ParentId", "parent_id"), new("Payload", "payload"),
                         new("CreatedAt", "created_at"), new("Total", "total")]),
                    new TableMapping("dbo_Parent", "public", "parent", [new("Id", "id"), new("Label", "label")])
                ]);
                var run = new PipelineRun(definition);
                await engine.CheckDefinitionAsync(definition, token);
                var target = new PostgresTarget(destination, definition.Id);
                var sqlSource = new SqlServerSource(connections, definition.Source, options.Value);
                var bound = await ReplicationEngine.BindAsync(definition, sqlSource, target, null, token);
                await VerifySnapshotFenceAsync(source, sourceAdmin.ConnectionString, sqlSource, bound, token);
                await engine.RunAsync(definition, run, PipelineAction.Initialize, token);
                Assert.True(run.View.Phase == PipelinePhase.Streaming, run.View.ActionError ?? run.View.Error);
                Assert.Equal(2L, await ScalarAsync(destination, "SELECT count(*) FROM parent", token));
                Assert.Equal("010203", await ScalarAsync(destination, "SELECT encode(payload, 'hex') FROM child WHERE id = 1", token));
                var baseline = await target.ReadStateAsync(null, forUpdate: false, token);
                Assert.NotNull(baseline.Checkpoint);

                await ExecuteAsync(source, """
                    BEGIN TRANSACTION;
                    UPDATE dbo.Parent SET Id = 20, Label = N'renamed key' WHERE Id = 2;
                    INSERT INTO dbo.Parent VALUES (3, N'parent');
                    INSERT INTO dbo.Child VALUES (3, 3, 0x99, NULL, 8.1234);
                    UPDATE dbo.Child SET Total = 9.1234 WHERE Id = 3;
                    COMMIT;
                    """, token);
                await WaitForCaptureAsync(source, 3, token);
                await engine.RunAsync(definition, run, null, token);
                Assert.True(run.View.Phase == PipelinePhase.Streaming, run.View.Error);
                Assert.Equal("renamed key", await ScalarAsync(destination, "SELECT label FROM parent WHERE id = 20", token));
                Assert.Equal(9.1234m, await ScalarAsync(destination, "SELECT total FROM child WHERE id = 3", token));

                var applied = await target.ReadStateAsync(null, forUpdate: false, token);
                Assert.True(applied.Checkpoint!.Lsn > baseline.Checkpoint!.Lsn);
                await engine.RunAsync(definition, run, PipelineAction.Pause, token);
                Assert.True((await target.ReadStateAsync(null, forUpdate: false, token)).Paused);

                await ExecuteAsync(destination, "INSERT INTO child (id, parent_id) VALUES (4, 1)", token);
                await ExecuteAsync(source, """
                    BEGIN TRANSACTION;
                    INSERT INTO dbo.Parent VALUES (4, N'whole transaction');
                    INSERT INTO dbo.Child (Id, ParentId) VALUES (4, 4);
                    COMMIT;
                    """, token);
                await WaitForCaptureAsync(source, 4, token);
                await engine.RunAsync(definition, run, null, token);
                Assert.Equal(PipelinePhase.Paused, run.View.Phase);
                Assert.Equal(0L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id = 4", token));
                await engine.RunAsync(definition, run, PipelineAction.Resume, token);
                Assert.Equal(PipelinePhase.Retrying, run.View.Phase);
                Assert.NotNull(run.View.FailedLsn);
                Assert.Equal(0L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id = 4", token));
                Assert.Equal(applied.Checkpoint, (await target.ReadStateAsync(null, forUpdate: false, token)).Checkpoint);

                await ExecuteAsync(destination, "DELETE FROM child WHERE id = 4", token);
                var restarted = new PipelineRun(definition);
                await engine.RunAsync(definition, restarted, null, token);
                Assert.True(restarted.View.Phase == PipelinePhase.Streaming, restarted.View.Error);
                Assert.Equal(1L, await ScalarAsync(destination, """
                    SELECT count(*) FROM parent JOIN child ON child.parent_id = parent.id
                    WHERE parent.id = 4 AND child.id = 4
                    """, token));
                await engine.RunAsync(definition, restarted, null, token);
                Assert.Equal(1L, await ScalarAsync(destination, "SELECT count(*) FROM child WHERE id = 4", token));

                await engine.RunAsync(definition, restarted, PipelineAction.Validate, token);
                var validated = await target.ReadStateAsync(null, forUpdate: false, token);
                Assert.True(validated.Validation.Count == 2, restarted.View.ActionError);
                Assert.All(validated.Validation, result => Assert.True(result.Matches, result.Table));
                await ExecuteAsync(destination, "UPDATE parent SET label = 'wrong' WHERE id = 4", token);
                await engine.RunAsync(definition, restarted, PipelineAction.Validate, token);
                var mismatch = (await target.ReadStateAsync(null, forUpdate: false, token)).Validation
                    .Single(result => result.Table == "public.parent");
                Assert.Equal(mismatch.SourceRows, mismatch.TargetRows);
                Assert.Equal(1, mismatch.MissingRows);
                Assert.Equal(1, mismatch.ExtraRows);

                await ExecuteAsync(source, "INSERT INTO dbo.Parent VALUES (5, N'pruned')", token);
                await WaitForCaptureAsync(source, 5, token);
                await Task.Delay(TimeSpan.FromMilliseconds(100), token);
                await ExecuteAsync(source, "INSERT INTO dbo.Parent VALUES (6, N'retained')", token);
                await WaitForCaptureAsync(source, 6, token);
                await ExecuteAsync(source, """
                    DECLARE @lsn binary(10) = (SELECT __$start_lsn FROM cdc.dbo_Parent_CT WHERE Id=6 AND __$operation=2);
                    DECLARE @failed int;
                    EXEC sys.sp_cdc_cleanup_change_table @capture_instance=N'dbo_Parent', @low_water_mark=@lsn,
                        @fCleanupFailed=@failed OUTPUT;
                    IF @failed <> 0 THROW 51000, 'Could not advance the test CDC low watermark.', 1;
                    """, token);
                await engine.RunAsync(definition, restarted, null, token);
                Assert.Equal(PipelinePhase.ReinitializationRequired, restarted.View.Phase);
                Assert.Contains("retention", restarted.View.Detail);
                Assert.Equal(0L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id IN (5,6)", token));

                await engine.RunAsync(definition, restarted, PipelineAction.Initialize, token);
                Assert.True(restarted.View.Phase == PipelinePhase.Streaming, restarted.View.ActionError);
                Assert.Equal(2L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id IN (5,6)", token));
                Assert.Equal("whole transaction", await ScalarAsync(destination, "SELECT label FROM parent WHERE id = 4", token));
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

    private static async Task VerifySnapshotFenceAsync(
        SqlConnection admin, string adminConnectionString, SqlServerSource source, BoundPipeline pipeline, CancellationToken token)
    {
        await using var writer = (SqlTransaction)await admin.BeginTransactionAsync(token);
        await using (var command = new SqlCommand("UPDATE dbo.Parent SET Label = N'before marker' WHERE Id = 1", admin, writer))
        {
            await command.ExecuteNonQueryAsync(token);
        }

        var openFence = source.StartFenceAsync(pipeline, token);
        using (var deadline = CancellationTokenSource.CreateLinkedTokenSource(token))
        {
            deadline.CancelAfter(TimeSpan.FromSeconds(4));
            await using var observer = new SqlConnection(adminConnectionString);
            await observer.OpenAsync(deadline.Token);
            await using var blocked = new SqlCommand("""
                SELECT COUNT(*) FROM sys.dm_tran_locks
                WHERE resource_database_id = DB_ID() AND resource_type = 'OBJECT'
                    AND resource_associated_entity_id = OBJECT_ID('dbo.Parent')
                    AND request_status = 'WAIT' AND request_mode = 'X'
                """, observer);
            while (await blocked.ExecuteScalarAsync(deadline.Token) is 0)
            {
                await Task.Delay(100, deadline.Token);
            }
        }

        await writer.CommitAsync(token);
        await using var fence = await openFence;
        var marker = await source.WaitForMarkerAsync(fence.Marker, token);
        Assert.False(marker.Lsn.IsZero);
        await ExecuteAsync(admin, "UPDATE dbo.Parent SET Label = N'after marker' WHERE Id = 1", token);
        var parent = pipeline.Tables.Single(table => table.Source.Name == "Parent");
        await using var snapshot = source.SnapshotQuery(fence, parent);
        await using var rows = await snapshot.ExecuteReaderAsync(token);
        var snapshotRows = new Dictionary<int, string?>();
        while (await rows.ReadAsync(token))
        {
            snapshotRows.Add(rows.GetInt32(0), rows.IsDBNull(1) ? null : rows.GetString(1));
        }

        Assert.Equal("before marker", snapshotRows[1]);
    }

    private static async Task WaitForCaptureAsync(SqlConnection connection, int id, CancellationToken token)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(45));
        while (true)
        {
            await using var command = new SqlCommand("SELECT COUNT(*) FROM cdc.dbo_Parent_CT WHERE Id = @id AND __$operation = 2", connection);
            command.Parameters.AddWithValue("id", id);
            if (await command.ExecuteScalarAsync(deadline.Token) is int count && count == 1)
            {
                return;
            }

            await Task.Delay(200, deadline.Token);
        }
    }

    private static async Task ExecuteAsync(SqlConnection connection, string sql, CancellationToken token)
    {
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(token);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken token)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(token);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken token)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(token);
    }
}
