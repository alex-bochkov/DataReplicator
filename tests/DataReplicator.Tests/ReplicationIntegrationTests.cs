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
                await ExecuteAsync(source, """
                    CREATE TABLE dbo.Parent (Id int NOT NULL PRIMARY KEY, Label nvarchar(80) NULL);
                    CREATE TABLE dbo.Child (Id bigint NOT NULL PRIMARY KEY, ParentId int NOT NULL REFERENCES dbo.Parent(Id),
                        Payload varbinary(max) NULL, CreatedAt datetime2(6) NULL, Total decimal(16,4) NULL);
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Parent',
                        @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Child',
                        @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
                    INSERT INTO dbo.Parent VALUES (1, N'initial'), (2, N'key update');
                    INSERT INTO dbo.Child VALUES (1, 1, 0x010203, '2026-12-01T13:14:15.123456', 100.1250);
                    """, token);
                await PrepareReadOnlyFixtureAsync(source, login, sourceReader.ConnectionString, token);
                await using var workload = new BackgroundWorkload(sourceAdmin.ConnectionString, token);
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
                await VerifySnapshotFenceAsync(source, sqlSource, bound, token);
                await engine.RunAsync(definition, run, PipelineAction.Initialize, token);
                Assert.True(run.View.Phase == PipelinePhase.Streaming, run.View.ActionError ?? run.View.Error);
                Assert.Equal(2L, await ScalarAsync(destination, "SELECT count(*) FROM parent", token));
                Assert.Equal("after snapshot", await ScalarAsync(destination, "SELECT label FROM parent WHERE id = 1", token));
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
                var failed = await target.ReadStateAsync(null, forUpdate: false, token);
                Assert.NotNull(failed.Checkpoint);
                Assert.NotNull(failed.FailedLsn);
                Assert.True(failed.Checkpoint.Lsn >= applied.Checkpoint.Lsn && failed.Checkpoint.Lsn < failed.FailedLsn.Value);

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
                var recovery = await engine.ReviewRecoveryAsync(definition, token);
                Assert.Equal(RecoveryStep.Pause, recovery.Step);
                Assert.NotEmpty(recovery.Source.Gaps);
                await engine.RunAsync(definition, restarted, PipelineAction.Pause, token);
                Assert.Equal(RecoveryStep.Replace, (await engine.ReviewRecoveryAsync(definition, token)).Step);
                Assert.Equal(0L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id IN (5,6)", token));

                await engine.RunAsync(definition, restarted, PipelineAction.Initialize, token);
                Assert.True(restarted.View.Phase == PipelinePhase.Streaming, restarted.View.ActionError);
                Assert.Equal(2L, await ScalarAsync(destination, "SELECT count(*) FROM parent WHERE id IN (5,6)", token));
                Assert.Equal("whole transaction", await ScalarAsync(destination, "SELECT label FROM parent WHERE id = 4", token));

                // A lost table cannot be reconstructed by replaying only changes after the checkpoint.
                var beforeDrop = await target.ReadStateAsync(null, false, token);
                await ExecuteAsync(destination, "DROP TABLE child", token);
                await engine.RunAsync(definition, restarted, null, token);
                Assert.Equal(PipelinePhase.ReinitializationRequired, restarted.View.Phase);
                Assert.Equal(beforeDrop.Checkpoint, (await target.ReadStateAsync(null, false, token)).Checkpoint);
                const string missingChild = "SELECT to_regclass('public.child') IS NULL";
                Assert.Equal(true, await ScalarAsync(destination, missingChild, token));

                // A late failure while publishing an existing table must also undo the new table.
                await ExecuteAsync(destination, "ALTER TABLE parent ADD CONSTRAINT reject_snapshot CHECK (id <> 1) NOT VALID", token);
                await engine.RunAsync(definition, restarted, PipelineAction.Initialize, token);
                Assert.Contains("23514", restarted.View.ActionError);
                Assert.Equal(true, await ScalarAsync(destination, missingChild, token));
                Assert.Equal(beforeDrop.Checkpoint, (await target.ReadStateAsync(null, false, token)).Checkpoint);
                Assert.Equal("after snapshot", await ScalarAsync(destination, "SELECT label FROM parent WHERE id = 1", token));
                await ExecuteAsync(destination, "ALTER TABLE parent DROP CONSTRAINT reject_snapshot", token);

                await engine.RunAsync(definition, restarted, PipelineAction.Initialize, token);
                Assert.True(restarted.View.Phase == PipelinePhase.Streaming, restarted.View.ActionError);
                Assert.Equal(3L, await ScalarAsync(destination, "SELECT count(*) FROM child", token));
                Assert.Equal(9.1234m, await ScalarAsync(destination, "SELECT total FROM child WHERE id = 3", token));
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

    private static async Task PrepareReadOnlyFixtureAsync(
        SqlConnection admin, string login, string readerConnection, CancellationToken token)
    {
        // Activity represents an existing, unrelated workload. Only the test
        // harness writes to it, and the application login cannot even read it.
        await ExecuteAsync(admin, $"""
            CREATE TABLE dbo.Activity (Id bigint IDENTITY PRIMARY KEY, EventTime datetime2 DEFAULT SYSUTCDATETIME());
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Activity',
                @role_name=NULL, @supports_net_changes=0;
            CREATE USER {Identifiers.Sql(login)} FOR LOGIN {Identifiers.Sql(login)};
            ALTER ROLE [data_replicator_cdc_reader] ADD MEMBER {Identifiers.Sql(login)};
            GRANT SELECT ON OBJECT::dbo.Parent TO [data_replicator_cdc_reader];
            GRANT SELECT ON OBJECT::dbo.Child TO [data_replicator_cdc_reader];
            GRANT SELECT ON OBJECT::cdc.dbo_Parent_CT TO [data_replicator_cdc_reader];
            GRANT SELECT ON OBJECT::cdc.dbo_Child_CT TO [data_replicator_cdc_reader];
            GRANT SELECT ON OBJECT::cdc.change_tables TO [data_replicator_cdc_reader];
            GRANT SELECT ON OBJECT::cdc.captured_columns TO [data_replicator_cdc_reader];
            GRANT SELECT ON OBJECT::cdc.ddl_history TO [data_replicator_cdc_reader];
            GRANT SELECT ON OBJECT::cdc.lsn_time_mapping TO [data_replicator_cdc_reader];
            DENY INSERT, UPDATE, DELETE, ALTER ON SCHEMA::dbo TO [data_replicator_cdc_reader];
            DENY CREATE TABLE TO [data_replicator_cdc_reader];
            """, token);
        await using var reader = new SqlConnection(readerConnection);
        await reader.OpenAsync(token);
        await using var permissions = new SqlCommand("""
            SELECT CASE WHEN HAS_PERMS_BY_NAME('dbo.Parent','OBJECT','SELECT') = 1
                AND HAS_PERMS_BY_NAME('dbo.Parent','OBJECT','INSERT') = 0
                AND HAS_PERMS_BY_NAME('dbo.Parent','OBJECT','UPDATE') = 0
                AND HAS_PERMS_BY_NAME('dbo.Parent','OBJECT','DELETE') = 0
                AND HAS_PERMS_BY_NAME('dbo.Parent','OBJECT','ALTER') = 0
                AND HAS_PERMS_BY_NAME(DB_NAME(),'DATABASE','CREATE TABLE') = 0 THEN 1 ELSE 0 END
            """, reader);
        Assert.Equal(1, await permissions.ExecuteScalarAsync(token));
        await AssertNoSourceMarkersAsync(admin, token);
        await WaitForCaptureAsync(admin, 1, token);
    }

    private static async Task AssertNoSourceMarkersAsync(SqlConnection admin, CancellationToken token)
    {
        await using var command = new SqlCommand("""
            SELECT CASE WHEN OBJECT_ID(N'dbo.DataReplicatorMarker') IS NULL
                AND NOT EXISTS (SELECT 1 FROM cdc.change_tables
                                WHERE capture_instance=N'dbo_DataReplicatorMarker')
                THEN 1 ELSE 0 END
            """, admin);
        Assert.Equal(1, await command.ExecuteScalarAsync(token));
    }

    private sealed class BackgroundWorkload : IAsyncDisposable
    {
        private readonly CancellationTokenSource stopping;
        private readonly Task workload;

        public BackgroundWorkload(string connectionString, CancellationToken token)
        {
            stopping = CancellationTokenSource.CreateLinkedTokenSource(token);
            workload = GenerateAsync(connectionString, stopping.Token);
        }

        private static async Task GenerateAsync(string connectionString, CancellationToken token)
        {
            await using var writer = new SqlConnection(connectionString);
            await writer.OpenAsync(token);
            while (!token.IsCancellationRequested)
            {
                await ExecuteAsync(writer, "INSERT INTO dbo.Activity DEFAULT VALUES", CancellationToken.None);
                await Task.Delay(TimeSpan.FromSeconds(2), token);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await stopping.CancelAsync();
            try { await workload; }
            catch (OperationCanceledException) when (stopping.IsCancellationRequested) { }
            finally { stopping.Dispose(); }
        }
    }

    private static async Task VerifySnapshotFenceAsync(
        SqlConnection admin, SqlServerSource source, BoundPipeline pipeline, CancellationToken token)
    {
        await using var writer = (SqlTransaction)await admin.BeginTransactionAsync(token);
        await using (var command = new SqlCommand("UPDATE dbo.Parent SET Label = N'uncommitted' WHERE Id = 1", admin, writer))
        {
            await command.ExecuteNonQueryAsync(token);
        }

        // The read-only snapshot must start with an open writer and stay stable
        // as both the open transaction and a subsequent write commit.
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(15));
        await using var fence = await source.StartFenceAsync(pipeline, deadline.Token);
        await writer.CommitAsync(deadline.Token);
        await ExecuteAsync(admin, "UPDATE dbo.Parent SET Label = N'after snapshot' WHERE Id = 1", deadline.Token);
        var parent = pipeline.Tables.Single(table => table.Source.Name == "Parent");
        await using (var snapshot = source.SnapshotQuery(fence, parent))
        await using (var rows = await snapshot.ExecuteReaderAsync(deadline.Token))
        {
            var snapshotRows = new Dictionary<int, string?>();
            while (await rows.ReadAsync(deadline.Token))
            {
                snapshotRows.Add(rows.GetInt32(0), rows.IsDBNull(1) ? null : rows.GetString(1));
            }
            Assert.Equal("initial", snapshotRows[1]);
        }

        // The new images must be available for overlap reconciliation even
        // though neither write was visible in the anchored source snapshot.
        using var captureDeadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        captureDeadline.CancelAfter(TimeSpan.FromSeconds(45));
        await using var after = new SqlCommand("""
            SELECT COUNT(*) FROM cdc.dbo_Parent_CT
            WHERE Id=1 AND Label=N'after snapshot' AND __$operation IN (2,4)
            """, admin);
        while (await after.ExecuteScalarAsync(captureDeadline.Token) is 0)
            await Task.Delay(200, captureDeadline.Token);

        var upper = await source.WaitForUpperAsync(fence, token);
        Assert.False(fence.Lower.Lsn.IsZero);
        Assert.True(upper.Lsn > fence.Lower.Lsn);
        Assert.True(upper.SourceTime > fence.AnchorTime.DateTime);
        var replay = await source.ReadWindowAsync(pipeline, fence.Lower, upper.Lsn, token);
        var labels = replay.Transactions.SelectMany(t => t.Changes)
            .Where(c => c.TableIndex == parent.Index && c.Operation is ChangeOperation.Insert or ChangeOperation.AfterUpdate)
            .Select(c => c.Values[1]);
        Assert.Equal(new object?[] { "uncommitted", "after snapshot" }, labels);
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
