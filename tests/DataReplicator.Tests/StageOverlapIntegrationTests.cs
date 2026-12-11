using DataReplicator.Replication;
using Npgsql;
using NpgsqlTypes;

namespace DataReplicator.Tests;

public sealed class StageOverlapIntegrationTests
{
    public static bool Configured => !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"));
    private static readonly Position Commit = new(new Lsn(Convert.FromHexString("00112233445566778899")), null);

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public async Task ReplayingOverlappingChangesConvergesWithoutTouchingLiveTables()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = deadline.Token;
        await using var db = new NpgsqlConnection(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"));
        await db.OpenAsync(token);
        var pipeline = await CreateTablesAsync(db, token);
        var target = new PostgresTarget(db, pipeline.Definition.Id);
        await using var tx = await target.BeginWriteAsync(token);
        await CreateStagesAsync(target, pipeline, tx, token);
        await using var seed = new NpgsqlCommand("""
            INSERT INTO dr_stage_0 VALUES (1,1,'reused'),(1,2,'already moved'),(2,1,'unchanged');
            INSERT INTO dr_stage_1 VALUES (1,1,'remove');
            """, db, tx);
        await seed.ExecuteNonQueryAsync(token);
        long[] counts = [3, 1];
        var overlap = new CdcTransaction(Commit, [
            new(0, ChangeOperation.Insert, [1, 1, "original"], null),
            new(0, ChangeOperation.AfterUpdate, [1, 2, "already moved"], [1, 1, "original"]),
            new(1, ChangeOperation.Delete, [1, 1, "remove"], null),
            new(0, ChangeOperation.Insert, [1, 1, "reused"], null),
            new(0, ChangeOperation.AfterUpdate, [1, 2, null], [1, 2, "already moved"]),
            new(0, ChangeOperation.AfterUpdate, [1, 3, "final"], [1, 2, null]),
            new(0, ChangeOperation.Delete, [1, 4, "absent"], null),
            new(1, ChangeOperation.Insert, [3, 1, null], null),
            new(1, ChangeOperation.Insert, [3, 2, "value"], null)
        ]);

        for (var repeat = 0; repeat < 2; repeat++)
        {
            await target.ReconcileStageAsync(pipeline, overlap, counts, tx, token);
            Assert.Equal([3L, 2L], counts);
            foreach (var table in pipeline.Tables)
            {
                Assert.Equal(counts[table.Index], await target.CountAsync(table.StageSql, tx, token));
                Assert.Equal(0, await target.CountAsync(table.LiveSql, tx, token));
            }
            await using var rows = new NpgsqlCommand("""
                SELECT (SELECT count(*) FROM dr_stage_0
                    WHERE (tenant,id,label) IN ((1,1,'reused'), (2,1,'unchanged'), (1,3,'final'))) = 3
                   AND (SELECT count(*) FROM dr_stage_1
                    WHERE tenant=3 AND ((id=1 AND label IS NULL) OR (id=2 AND label='value'))) = 2
                """, db, tx);
            Assert.True(await rows.ExecuteScalarAsync(token) is true);
        }

        // Missing deletes can already be reflected by a snapshot. They must
        // continue to fail when applied to the live database.
        var missing = new CdcTransaction(Commit, [new(0, ChangeOperation.Delete, [1, 4, null], null)]);
        await Assert.ThrowsAsync<TransactionApplyException>(() =>
            target.ApplyAsync(pipeline, missing, tx, staging: false, token));
    }

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public async Task FailedChunkPreservesCountsAndRollsBackTheWholeStage()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = deadline.Token;
        await using var db = new NpgsqlConnection(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"));
        await db.OpenAsync(token);
        var pipeline = await CreateTablesAsync(db, token);
        var target = new PostgresTarget(db, pipeline.Definition.Id);
        await using var tx = await target.BeginWriteAsync(token);
        await CreateStagesAsync(target, pipeline, tx, token);
        await using var constraint = new NpgsqlCommand("ALTER TABLE dr_stage_1 ADD CHECK (id > 0)", db, tx);
        await constraint.ExecuteNonQueryAsync(token);
        await tx.SaveAsync("before_overlap", token);
        long[] counts = [0, 0];
        var changes = Enumerable.Range(1, 256)
            .Select(i => new Change(0, ChangeOperation.Insert, [1, i, "first chunk"], null))
            .Append(new Change(1, ChangeOperation.Insert, [2, -1, "invalid"], null)).ToArray();
        var failure = await Assert.ThrowsAsync<TransactionApplyException>(() =>
            target.ReconcileStageAsync(pipeline, new CdcTransaction(Commit, changes), counts, tx, token));
        Assert.Equal(Commit.Lsn, failure.Lsn);
        Assert.IsType<PostgresException>(failure.InnerException);
        Assert.Equal([0L, 0L], counts);
        await tx.RollbackAsync("before_overlap", token);
        foreach (var table in pipeline.Tables)
            Assert.Equal(0, await target.CountAsync(table.StageSql, tx, token));

        var unpaired = new CdcTransaction(Commit, [new(0, ChangeOperation.AfterUpdate, [1, 1, "x"], null)]);
        await Assert.ThrowsAsync<TransactionApplyException>(() =>
            target.ReconcileStageAsync(pipeline, unpaired, counts, tx, token));
    }

    private static async Task<BoundPipeline> CreateTablesAsync(NpgsqlConnection db, CancellationToken token)
    {
        await using var create = new NpgsqlCommand("""
            CREATE TEMP TABLE first_live (tenant integer, id integer, label text, PRIMARY KEY (tenant,id));
            CREATE TEMP TABLE second_live (LIKE first_live INCLUDING ALL);
            """, db);
        await create.ExecuteNonQueryAsync(token);
        var columns = new[] { "tenant", "id", "label" }.Select((name, index) =>
        {
            var key = index < 2;
            var source = new SourceColumn(name, key ? "int" : "nvarchar", 4, 0, 0, false,
                !key, key ? index + 1 : 0, index + 1, null, null, null, null, null);
            var destination = new TargetColumn(name, key ? "int4" : "text", -1, key, false, false, "", null);
            return new BoundColumn(source, destination, key ? NpgsqlDbType.Integer : NpgsqlDbType.Text);
        }).ToArray();
        var tables = new[] { "first_live", "second_live" }.Select((name, index) =>
        {
            var source = new SourceTable(name, "dbo", name, index, index, true, 2, columns.Select(c => c.Source).ToArray());
            var mapping = new TableMapping(name, "pg_temp", name,
                columns.Select(c => new ColumnMapping(c.Source.Name, c.Target.Name)).ToArray());
            var destination = new TargetTable((uint)index, "r", false, false, false,
                ["tenant", "id"], columns.Select(c => c.Target).ToArray());
            return new BoundTable(index, source, mapping, destination, columns, [0, 1]);
        }).ToArray();
        var definition = new PipelineDefinition(Guid.NewGuid(), "Overlap", "Source", "Target",
            tables.Select(t => t.Mapping).ToArray());
        return new BoundPipeline(definition, tables, tables, "", "");
    }

    private static async Task CreateStagesAsync(PostgresTarget target, BoundPipeline pipeline,
        NpgsqlTransaction tx, CancellationToken token)
    {
        foreach (var table in pipeline.Tables)
        {
            await target.CreateStageAsync(table, tx, token);
            await target.KeyStageAsync(table, tx, token);
        }
    }
}
