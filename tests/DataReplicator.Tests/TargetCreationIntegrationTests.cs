using DataReplicator.Replication;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class TargetCreationIntegrationTests
{
    public static bool Configured => RuntimeIntegrationTests.Configured;

    private static readonly SourceColumn Id = new("Id", "int", 4, 10, 0, false, false, 1, 1, null, "int", 4, 10, 0);
    private static readonly SourceSchema Schema = new(Guid.NewGuid(), Guid.NewGuid(), true,
    [
        new("dbo_Orders", "dbo", "Orders", 101, 201, true, 2, [
            Id with { KeyOrder = 2 },
            Id with { Name = "Tenant", Ordinal = 2 },
            new("Total", "decimal", 9, 16, 4, false, true, 0, 3, null, "decimal", 9, 16, 4),
            new("Note", "nvarchar", -1, 0, 0, false, false, 0, 4, null, "nvarchar", -1, 0, 0),
            Id with { Name = "Unmapped", KeyOrder = 0, Ordinal = 5 }
        ]),
        new("dbo_B", "dbo", "B", 102, 202, true, 1, [Id])
    ]);

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task CreatesOnlyMappedColumnsAndBindsTheRealTableWithOrderedKeys() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            var mapping = new TableMapping("dbo_Orders", "Sales Data", "Order\"s", [
                new("Total", "amount"), new("Id", "order"), new("Note", "Line\"Note"), new("Tenant", "tenant id")
            ]);
            var pipeline = new PipelineDefinition(Guid.NewGuid(), "test", "s", "t", [mapping]);
            var target = new PostgresTarget(db, pipeline.Id);
            await using var tx = await target.BeginWriteAsync(token);
            await using var setup = new NpgsqlCommand("CREATE SCHEMA \"Sales Data\"", db, tx);
            await setup.ExecuteNonQueryAsync(token);

            var incomplete = pipeline with { Tables = [mapping with { Columns = mapping.Columns[..^1] }] };
            var error = await Assert.ThrowsAsync<ReplicationException>(() =>
                ReplicationEngine.BindSchemaAsync(incomplete, Schema, target, tx, token, createMissing: true));
            Assert.Contains("complete source primary key", error.Message);
            await Assert.ThrowsAsync<ReinitializationRequiredException>(() =>
                ReplicationEngine.BindSchemaAsync(pipeline, Schema, target, tx, token));

            var bound = await ReplicationEngine.BindSchemaAsync(pipeline, Schema, target, tx, token, createMissing: true);
            var table = Assert.Single(bound.Tables).Target;
            Assert.Equal(["tenant id", "order"], table.Key);
            Assert.Equal(["amount", "order", "Line\"Note", "tenant id"], table.Columns.Select(c => c.Name));
            Assert.Equal(["numeric", "int4", "text", "int4"], table.Columns.Select(c => c.Type));
            Assert.Equal([false, true, true, true], table.Columns.Select(c => c.NotNull));
            Assert.Equal((16 << 16) + 4 + 4, table.Columns[0].TypeModifier);
            await tx.CommitAsync(token);

            // Bind again from committed metadata. Repeating setup must preserve the table OID.
            await using var repeat = await target.BeginWriteAsync(token);
            var unchanged = await ReplicationEngine.BindSchemaAsync(pipeline, Schema, target, repeat, token, createMissing: true);
            Assert.Equal(bound.Signature, unchanged.Signature);
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task PrebuiltTablesDoNotRequireCreateAndIncompatibleTablesAreNeverChanged() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            var mapping = new TableMapping("dbo_B", "restricted", "existing", [new("Id", "id")]);
            var pipeline = new PipelineDefinition(Guid.NewGuid(), "test", "s", "t", [mapping]);
            var target = new PostgresTarget(db, pipeline.Id);
            await using var tx = await target.BeginWriteAsync(token);
            var role = "dr_role_" + Guid.NewGuid().ToString("N");
            await using var setup = new NpgsqlCommand($"""
                CREATE SCHEMA restricted;
                CREATE TABLE restricted.existing (id integer PRIMARY KEY, extra text DEFAULT 'kept');
                CREATE TABLE restricted.incompatible (id text PRIMARY KEY);
                CREATE ROLE {role};
                GRANT USAGE ON SCHEMA restricted TO {role};
                GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA restricted TO {role};
                SET LOCAL ROLE {role};
                """, db, tx);
            await setup.ExecuteNonQueryAsync(token);
            Task<BoundPipeline> Bind(string name) => ReplicationEngine.BindSchemaAsync(
                pipeline with { Tables = [mapping with { TargetTable = name }] }, Schema, target, tx, token, createMissing: true);

            var existing = await Bind("existing");
            Assert.Equal("extra", existing.Tables[0].Target.Columns[1].Name);
            var incompatible = await Assert.ThrowsAsync<ReplicationException>(() => Bind("incompatible"));
            Assert.Contains("Cannot map", incompatible.Message);
            var denied = await Assert.ThrowsAsync<ReplicationException>(() => Bind("missing"));
            Assert.Contains("USAGE and CREATE on schema restricted", denied.Message);
            // Rolling the transaction back also removes the temporary role.
        });
}
