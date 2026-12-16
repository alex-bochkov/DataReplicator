using DataReplicator.Pages;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace DataReplicator.Tests;

public sealed partial class ReplicationIntegrationTests
{
    private static async Task VerifySchemaReviewAsync(SqlConnection source, NpgsqlConnection queue,
        PipelineDefinition pipeline, ReplicationEngine publisher, PipelineRun run, CancellationToken token)
    {
        // The fixture simulates an external migration. The publisher still uses its read-only login.
        await ExecuteAsync(source, "ALTER TABLE dbo.Parent ADD ReviewOnly nvarchar(20) NULL", token);
        await ExecuteAsync(source, "INSERT INTO dbo.Parent (Id, Label, ReviewOnly) VALUES (5, N'new', N'not captured')", token);
        await WaitForCaptureAsync(source, 5, token);
        await using var command = new SqlCommand("""
            SELECT TOP (1) ddl_lsn FROM cdc.ddl_history
            WHERE object_id = OBJECT_ID('cdc.dbo_Parent_CT') ORDER BY ddl_lsn DESC
            """, source);
        var ddl = new Lsn(Assert.IsType<byte[]>(await command.ExecuteScalarAsync(token)));
        var distributor = new PostgresDistributor(queue, pipeline);
        var before = (await distributor.ReadAsync(token))!.Captured;
        Assert.True(ddl > before.Lsn);
        for (var pass = 0; pass < 2; pass++)
        {
            await Assert.ThrowsAsync<ReinitializationRequiredException>(async () =>
            {
                while (await publisher.CaptureAsync(pipeline, run, token)) { }
            });
            Assert.Equal(before, (await distributor.ReadAsync(token))!.Captured);
        }
        var review = Assert.Single(await SchemaReview.ReadAsync(queue, pipeline.EffectiveStreamId, token));
        Assert.Equal(ddl.ToString(), review.DdlLsn);
        Assert.Equal(before.Lsn.ToString(), review.After);
        Assert.Contains(review.Findings, f => f.Capture == "dbo_Parent" && f.Change.Contains("ReviewOnly")
            && f.Change.Contains("outside") && f.Action.Contains("backfill"));
    }
}

public sealed class SchemaReviewTests
{
    private static readonly PipelineDefinition Pipeline = new(Guid.NewGuid(), "Review", "sql", "pg",
        [new("dbo_Parent", "public", "parent", [new("Id", "id"), new("Label", "label")])], Distributor: "queue");
    private static readonly SourceColumn Id = new("Id", "int", 4, 10, 0, false, false, 1, 1, null, "int", 4, 10, 0);
    private static readonly SourceColumn Label = new("Label", "nvarchar", 40, 0, 0, false, true, 0, 2, null, "nvarchar", 40, 0, 0);
    private static readonly SourceTable Parent = new("dbo_Parent", "dbo", "Parent", 101, 201, true, 1, [Id, Label]);
    private static readonly SourceSchema Original = new(Guid.NewGuid(), Guid.NewGuid(), true, [Parent]);

    [Fact]
    public void LegacyMarkerIsIgnoredButMappedColumnChangesAreReported()
    {
        var legacy = Original with { Tables = [Parent, Parent with { CaptureInstance = "legacy_marker" }] };
        Assert.Empty(SchemaReview.Compare(Pipeline, legacy, Original));
        var resized = Parent with { Columns = [Id, Label with { Length = 80 }] };
        var change = Assert.Single(SchemaReview.Compare(Pipeline, legacy, Original with { Tables = [resized] }));
        Assert.Contains("Label", change.Change);
        Assert.Contains("bytes 40", change.Change);
        Assert.Contains("bytes 80", change.Change);
        Assert.Contains("every subscriber", change.Action);
    }

    [Fact]
    public void MissingOrReplacedCapturesRequireReviewBeforeComparingColumns()
    {
        var missing = Assert.Single(SchemaReview.Compare(Pipeline, Original, Original with { Tables = [] }));
        Assert.Contains("missing", missing.Change);
        var changed = Parent with { SourceId = 102, Columns = [] };
        var replaced = Assert.Single(SchemaReview.Compare(Pipeline, Original, Original with { Tables = [changed] }));
        Assert.Contains("object ID", replaced.Change);
        var restored = Assert.Single(SchemaReview.Compare(Pipeline, Original, Original with { RecoveryFork = Guid.NewGuid() }));
        Assert.Contains("recovery fork", restored.Change);
    }

    public static bool Configured => RuntimeIntegrationTests.Configured;

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task ReviewsPersistAcrossConnectionsAndDeduplicateAtTheSameBoundary() =>
        RuntimeIntegrationTests.WithDatabase(async (db, connection, token) =>
        {
            var store = new PostgresDistributor(db, Pipeline);
            var checkpoint = new Position(new Lsn(Convert.FromHexString("00000000000000000001")), null);
            await store.RegisterAsync(Original, "source", checkpoint, token);
            var stream = Pipeline.EffectiveStreamId;
            var findings = SchemaReview.Compare(Pipeline, Original, Original with { Tables = [] });
            Assert.True(await SchemaReview.SaveAsync(db, stream, checkpoint.Lsn, null, findings, token));
            Assert.False(await SchemaReview.SaveAsync(db, stream, checkpoint.Lsn, null, findings, token));
            var ddl = new Lsn(Convert.FromHexString("00000000000000000002"));
            SchemaReview.AddHistory(findings, [new("dbo_Parent", ddl, false)],
                [new("dbo_Parent", "NewColumn", "int", true), new("unrelated", "OtherColumn", "int", true)]);
            Assert.True(await SchemaReview.SaveAsync(db, stream, checkpoint.Lsn, ddl, findings, token));

            await using var reader = new NpgsqlConnection(connection);
            await reader.OpenAsync(token);
            var reviews = await SchemaReview.ReadAsync(reader, stream, token);
            Assert.Equal(2, reviews.Count);
            Assert.All(reviews, review => Assert.Equal(checkpoint.Lsn.ToString(), review.After));
            Assert.Single(reviews, review => review.DdlLsn is null);
            var latest = Assert.Single(reviews, review => review.DdlLsn == ddl.ToString());
            Assert.Contains(latest.Findings, f => f.Change.Contains("NewColumn") && f.Action.Contains("backfill"));
            Assert.DoesNotContain(latest.Findings, f => f.Capture == "unrelated");
            Assert.Equal(checkpoint, (await store.ReadAsync(token))!.Captured);
            Assert.Empty(await SchemaReview.ReadAsync(reader, Guid.NewGuid(), token));
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task DistributorUpgradePreservesLegacyCheckpointsAndQueuedData() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            var store = new PostgresDistributor(db, Pipeline);
            var oldSchema = Original with { Tables = [Parent, Parent with
                { CaptureInstance = "dbo_DataReplicatorMarker", Name = "DataReplicatorMarker", SourceId = 102, ChangeId = 202 }] };
            var start = new Position(new Lsn(Convert.FromHexString("00000000000000000001")), null);
            var queued = new Position(new Lsn(Convert.FromHexString("00000000000000000012")), null);
            var next = new Position(new Lsn(Convert.FromHexString("00000000000000000015")), null);
            await store.RegisterAsync(oldSchema, "source", start, token);
            await store.AcknowledgeAsync(start, token);
            async Task CaptureAsync(Position position, int id)
            {
                await using var tx = await db.BeginTransactionAsync(token);
                Assert.True(await store.LockAsync(false, token));
                var row = new Change(0, ChangeOperation.Insert, [id, "row"], null);
                var window = new CdcWindow(position, DateTime.UtcNow, position,
                    [new CdcTransaction(position, [row])], new Dictionary<string, Lsn>(), [1]);
                await store.PublishAsync((await store.ReadAsync(token))!, window, 1024, token);
                await tx.CommitAsync(token);
            }
            await CaptureAsync(queued, 42);

            // Reconstruct the v1 catalog with the original capture fingerprint.
            var signature = BoundPipeline.Fingerprint(new
            {
                Source = BoundPipeline.Fingerprint(new
                    { oldSchema.DatabaseId, oldSchema.RecoveryFork, oldSchema.SnapshotEnabled, oldSchema.Tables }),
                Projection = Pipeline.Tables.Select(t => new { t.CaptureInstance, Names = t.Columns.Select(c => c.Source) })
            });
            await using var oldVersion = new NpgsqlCommand("""
                DROP TABLE data_replicator_distributor.markers, data_replicator_distributor.schema_reviews;
                DROP TABLE data_replicator_distributor.transaction_chunks;
                DELETE FROM data_replicator_distributor.schema_version WHERE version>=2;
                UPDATE data_replicator_distributor.streams SET capture_signature=@signature;
                CREATE TABLE parent (id integer PRIMARY KEY, label text);
                """, db);
            oldVersion.Parameters.AddWithValue("signature", signature);
            await oldVersion.ExecuteNonQueryAsync(token);
            await store.EnsureAsync(token);
            await store.EnsureAsync(token);
            var state = (await store.ReadAsync(token))!;
            Assert.Equal(queued, state.Captured);
            Assert.Equal(start.Lsn, state.Acknowledged);
            Assert.Equal(start.Lsn, state.Snapshot);
            Assert.Equal(SqlServerSource.Signature(Original, Pipeline), CapturePlan.Create(Pipeline, state.Schema).SourceSignature);
            var target = new PostgresTarget(db, Pipeline.Id);
            var bound = await ReplicationEngine.BindSchemaAsync(Pipeline, state.Schema, target, null, token);
            Assert.NotNull(bound.LegacySignature);
            var legacy = bound.RequireSignature(bound.LegacySignature);
            Assert.Equal(bound.LegacySignature, legacy.Signature);
            Assert.Throws<ReinitializationRequiredException>(() => bound.RequireSignature("unknown"));
            await CaptureAsync(next, 43);
            Assert.Equal(42, Assert.Single((await store.NextAsync(legacy, start.Lsn, next.Lsn, token)).Changes).Values[0]);
            Assert.Equal(43, Assert.Single((await store.NextAsync(legacy, queued.Lsn, next.Lsn, token)).Changes).Values[0]);
            await store.RecordMarkerAsync("validation", new SnapshotBoundary(queued, next, DateTimeOffset.UtcNow), token);
            Assert.Empty(await SchemaReview.ReadAsync(db, Pipeline.EffectiveStreamId, token));
            Assert.Equal(start.Lsn, (await store.ReadAsync(token))!.Acknowledged);
        });

    [Fact]
    public void ReviewIsAdminOnly()
    {
        var authorization = Assert.Single(typeof(SchemaModel).GetCustomAttributes(typeof(AuthorizeAttribute), false));
        Assert.Equal("Admin", Assert.IsType<AuthorizeAttribute>(authorization).Roles);
    }
}
