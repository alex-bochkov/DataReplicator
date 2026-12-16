using DataReplicator.Replication;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;

namespace DataReplicator.Tests;

public sealed partial class ReplicationIntegrationTests
{
    [Fact(Skip = "Requires a disposable CDC source", SkipUnless = nameof(DatabasesConfigured))]
    public async Task DiscoveryBlocksOnlyMappedColumnsWithUnsafeCdcCodePages()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = deadline.Token;
        var db = "dr_encoding_" + Guid.NewGuid().ToString("N");
        var builder = new SqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_SQLSERVER"))
            { InitialCatalog = "master", Pooling = false };
        await using var admin = new SqlConnection(builder.ConnectionString);
        await admin.OpenAsync(token);
        await ExecuteAsync(admin, $"CREATE DATABASE [{db}] COLLATE SQL_Latin1_General_CP1_CI_AS", token);
        try
        {
            builder.InitialCatalog = db;
            await using var fixture = new SqlConnection(builder.ConnectionString);
            await fixture.OpenAsync(token);
            await ExecuteAsync(fixture, "EXEC sys.sp_cdc_enable_db", token);
            await ExecuteAsync(fixture, """
                CREATE TABLE dbo.Labels (id int PRIMARY KEY,
                    safe varchar(80) COLLATE Latin1_General_100_BIN2,
                    unicode_label nvarchar(80) COLLATE Japanese_CI_AS,
                    unsafe_label varchar(80) COLLATE Latin1_General_100_BIN2_UTF8);
                EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Labels',
                    @role_name=NULL, @supports_net_changes=0;
                """, token);
            var config = new ReplicationOptions { Sources = new() { ["s"] = builder.ConnectionString } };
            using var connections = new DatabaseConnections(Options.Create(config));
            var schema = await new SqlServerSource(connections, "s", config).InspectAsync(token);
            PipelineDefinition Pipeline(string column) => new(Guid.NewGuid(), "encoding", "s", "t",
                [new TableMapping("dbo_Labels", "public", "labels", [new("id", "id"), new(column, "label")])]);
            Assert.NotEmpty(SqlServerSource.Signature(schema, Pipeline("safe")));
            Assert.NotEmpty(SqlServerSource.Signature(schema, Pipeline("unicode_label")));
            var error = Assert.Throws<DataIntegrityException>(() =>
                SqlServerSource.Signature(schema, Pipeline("unsafe_label")));
            Assert.Contains("unsafe_label", error.Message);
            Assert.Contains("code page", error.Message);
        }
        finally
        {
            await ExecuteAsync(admin, $"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE", CancellationToken.None);
            await ExecuteAsync(admin, $"DROP DATABASE [{db}]", CancellationToken.None);
        }
    }
}
