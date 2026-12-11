using System.Text;
using DataReplicator.Replication;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.FileProviders;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class ControlPlaneTests
{
    private static readonly ReplicationOptions Settings = new()
    {
        Sources = new() { ["source"] = "Server=sql;Database=source" },
        Distributors = new() { ["queue"] = "Host=127.0.0.1;Database=distribution" },
        Targets = new()
        {
            ["A"] = "Host=localhost;Database=dest",
            ["B"] = "Host=pg2;Database=dest",
            ["alias"] = "Host=127.0.0.1;Database=dest",
            ["invalid"] = "Host=localhost;Database=distribution"
        }
    };

    [Fact]
    public void SharedStreamsRequireMatchingCaptureAndDistinctDestinationTables()
    {
        var a = new PipelineDefinition(Guid.NewGuid(), "A", "source", "A",
            [new("dbo_parent", "public", "parent", [new("Id", "id")])], "queue");
        var b = a with { Name = "B", Id = Guid.NewGuid(), Target = "B", StreamId = a.Id };
        PipelineCatalog.ValidateCatalog([a, b], Settings);
        var renamed = b with { Tables = [new("dbo_parent", "public", "copy", [new("Id", "key")])] };
        PipelineCatalog.ValidateCatalog([a, renamed], Settings);
        var bad = b with { Tables = [new("dbo_child", "public", "parent", [new("Id", "id")])] };
        Assert.Throws<ReplicationException>(() => PipelineCatalog.ValidateCatalog([a, bad], Settings));
        Assert.Throws<ReplicationException>(() => PipelineCatalog.ValidateCatalog([a, b with { Target = "alias" }], Settings));
        Assert.Throws<ReplicationException>(() => PipelineCatalog.ValidateCatalog([a with { Target = "invalid" }], Settings));
    }

    [Fact]
    public void TargetAndDistributorUseIndependentConnectionPools()
    {
        using var connections = new DatabaseConnections(Options.Create(Settings));
        Assert.Same(connections.Distributor("queue"), connections.Distributor("queue"));
        Assert.NotSame(connections.Target("invalid"), connections.Distributor("queue"));
        Assert.Throws<ReplicationException>(() => connections.Distributor("A"));
    }
}

public sealed class ControlPlaneIntegrationTests
{
    public static bool Configured => !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"));

    private sealed class TestEnvironment(string path) : IWebHostEnvironment
    {
        public string ApplicationName { get; set; } = "DataReplicator.Tests";
        public string EnvironmentName { get; set; } = "Test";
        public string ContentRootPath { get; set; } = path;
        public IFileProvider ContentRootFileProvider { get; set; } = new NullFileProvider();
        public string WebRootPath { get; set; } = path;
        public IFileProvider WebRootFileProvider { get; set; } = new NullFileProvider();
    }

    [Fact(Skip = "Requires a disposable DR_TEST_POSTGRES.", SkipUnless = nameof(Configured))]
    public async Task EncryptedCatalogSurvivesRestartAndSerializesUpdatesAcrossNodes()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        var name = "dr_control_" + Guid.NewGuid().ToString("N");
        var connection = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_POSTGRES"))
            { Database = "postgres", Pooling = false };
        await using var admin = new NpgsqlConnection(connection.ConnectionString);
        await admin.OpenAsync(token);
        var root = Directory.CreateTempSubdirectory();
        await using var create = new NpgsqlCommand($"CREATE DATABASE {Identifiers.Pg(name)}", admin);
        await create.ExecuteNonQueryAsync(token);
        try
        {
            connection.Database = name;
            var db = connection.ConnectionString;
            var adminPassword = Guid.NewGuid().ToString("N");
            var operatorPassword = Guid.NewGuid().ToString("N");
            using var services = new ServiceCollection().AddOptions().BuildServiceProvider();
            var options = services.GetRequiredService<IOptionsMonitor<ReplicationOptions>>();
            var environment = new TestEnvironment(root.FullName);
            ControlPlane Controller(string id)
            {
                var folder = root.CreateSubdirectory(id);
                return new ControlPlane(options, DataProtectionProvider.Create(folder.CreateSubdirectory("keys")),
                    new NodeStorage(folder.FullName), environment);
            }
            var first = Controller("first");
            Assert.True(first.NeedsSetup);
            await first.InitializeAsync(db, adminPassword, operatorPassword, false, token);
            Assert.Equal("Admin", first.Authenticate(adminPassword));
            Assert.Equal("Operator", first.Authenticate(operatorPassword));
            Assert.Null(first.Authenticate("wrong"));
            Assert.DoesNotContain(name, Encoding.UTF8.GetString(await File.ReadAllBytesAsync(
                Path.Combine(root.FullName, "first", "node.bin"), token)));

            await Assert.ThrowsAsync<ReplicationException>(() => first.SetNodeEnabledAsync(first.NodeId, false, token));
            var other = Controller("other");
            await Assert.ThrowsAsync<ReplicationException>(() => other.InitializeAsync(db, operatorPassword, null, true, token));
            Assert.True(other.NeedsSetup);
            await other.InitializeAsync(db, adminPassword, null, true, token);
            Assert.NotEqual(first.NodeId, other.NodeId);
            Assert.Equal(2, (await other.NodesAsync(token)).Count);
            await other.SetNodeEnabledAsync(first.NodeId, false, token);
            await first.RefreshAsync(token);
            Assert.False(first.AllowWork);
            await first.SetNodeEnabledAsync(first.NodeId, true, token);
            Assert.True(first.AllowWork);
            await Task.WhenAll(
                first.SaveEndpointAsync(EndpointKind.Distributor, "test-queue", db, false, token),
                other.SaveSettingsAsync(new ReplicationOptions { PollSeconds = 12 }, token));
            await first.RefreshAsync(token);
            Assert.Equal(12, first.Value.PollSeconds);
            Assert.Equal(name, await first.TestEndpointAsync(EndpointKind.Distributor, "test-queue", null, token));
            await Assert.ThrowsAsync<ReplicationException>(() => first.SaveSettingsAsync(new ReplicationOptions { PollSeconds = -1 }, token));

            var restarted = Controller("first");
            Assert.Equal(first.NodeId, restarted.NodeId);
            Assert.False(restarted.NeedsSetup);
            Assert.False(restarted.Ready);
            await Assert.ThrowsAsync<ReplicationException>(() => restarted.RecoverAsync(db, operatorPassword, token));
            Assert.Equal(0L, restarted.ConnectionVersion);
            var updated = new NpgsqlConnectionStringBuilder(db) { KeepAlive = 30 }.ConnectionString;
            await restarted.RecoverAsync(updated, adminPassword, token);
            Assert.Equal(1L, restarted.ConnectionVersion);
            Assert.Equal(first.NodeId, restarted.NodeId);
            Assert.True(restarted.Ready);
            restarted = Controller("first");
            await restarted.RefreshAsync(token);
            await using (var dedicated = await restarted.OpenControlConnectionAsync(token, dedicated: true))
            {
                var opened = new NpgsqlConnectionStringBuilder(dedicated.ConnectionString);
                Assert.False(opened.Pooling);
                Assert.Equal(30, opened.KeepAlive);
            }
            Assert.Equal("Admin", restarted.Authenticate(adminPassword));
            Assert.Equal(12, restarted.Value.PollSeconds);
            Assert.Equal(db, restarted.Value.Distributors["test-queue"]);
            await using var catalog = await restarted.OpenControlConnectionAsync(token);
            await using var read = new NpgsqlCommand("SELECT payload FROM data_replicator_control.catalog", catalog);
            var payload = Assert.IsType<byte[]>(await read.ExecuteScalarAsync(token));
            Assert.DoesNotContain(name, Encoding.UTF8.GetString(payload));
            await other.RemoveEndpointAsync(EndpointKind.Distributor, "test-queue", token);
            await restarted.RefreshAsync(token);
            Assert.Empty(restarted.Value.Distributors);
            await using var corrupt = new NpgsqlCommand("UPDATE data_replicator_control.catalog SET revision = revision + 1", catalog);
            await corrupt.ExecuteNonQueryAsync(token);
            await Assert.ThrowsAsync<ReplicationException>(() => restarted.RefreshAsync(token));
            Assert.Equal(12, restarted.Value.PollSeconds);
        }
        finally
        {
            await using var drop = new NpgsqlCommand($"DROP DATABASE {Identifiers.Pg(name)} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
            root.Delete(true);
        }
    }
}
