using System.Reflection;
using DataReplicator.Pages;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class DashboardConfigurationTests
{
    [Theory]
    [InlineData(typeof(ConnectionsModel))]
    [InlineData(typeof(SettingsModel))]
    [InlineData(typeof(AlertPoliciesModel))]
    [InlineData(typeof(NotificationsModel))]
    [InlineData(typeof(ClusterModel))]
    [InlineData(typeof(SetupModel))]
    public void OnlyAdministratorsConfigureReplication(Type page)
    {
        Assert.Equal("Admin", page.GetCustomAttribute<AuthorizeAttribute>()?.Roles);
    }

    [Fact]
    public void SqlSourceDefaultsToWindowsAuthenticationAndCertificateValidation()
    {
        var input = new ConnectionsModel.EndpointInput
        {
            Kind = EndpointKind.Source, Host = "source.example", Port = 1433, Database = "test"
        };

        var sql = new SqlConnectionStringBuilder(input.BuildConnectionString());
        Assert.Equal("source.example,1433", sql.DataSource);
        Assert.True(sql.IntegratedSecurity);
        Assert.False(sql.TrustServerCertificate);
        Assert.Equal(SqlConnectionEncryptOption.Mandatory, sql.Encrypt);
        input.Password = "password-without-account";
        Assert.Throws<ReplicationException>(() => input.BuildConnectionString());
    }

    [Theory]
    [InlineData(EndpointKind.Distributor)]
    [InlineData(EndpointKind.Target)]
    public void PostgresConnectionFieldsRoundTripThroughTheDriver(EndpointKind kind)
    {
        var input = new ConnectionsModel.EndpointInput
        {
            Kind = kind, Host = "pg.example", Database = kind.ToString(), UserName = "replication",
            Password = "example;with=delimiter"
        };
        var postgres = new NpgsqlConnectionStringBuilder(input.BuildConnectionString());
        Assert.Equal(input.Database, postgres.Database);
        Assert.Equal(SslMode.VerifyFull, postgres.SslMode);
        Assert.Equal(5432, postgres.Port);
        Assert.Equal(input.Password, postgres.Password);
    }

    [Theory]
    [InlineData("Multiplexing=False;Write Coalescing Buffer Threshold Bytes=8192")]
    [InlineData("multiplexing=true;WriteCoalescingBufferThresholdBytes=4096")]
    public void OlderPostgresProfilesKeepCredentialsAndSessionSettings(string legacy)
    {
        const string connection = "Host=pg;Database=control;Password='value;Multiplexing=False';Pooling=False;Keepalive=30";
        var settings = DatabaseConnections.Postgres($"{connection};{legacy}", 15);
        Assert.Equal("value;Multiplexing=False", settings.Password);
        Assert.False(settings.Pooling);
        Assert.Equal(30, settings.KeepAlive);
        Assert.Equal(15, settings.CommandTimeout);
        Assert.Throws<ReplicationException>(() =>
            DatabaseConnections.Postgres($"{connection};{legacy};InvalidOption=1", 15));
    }

    [Fact]
    public void RoutesRequireAnExplicitDeliveryChoiceAndCompatibleSubscription()
    {
        var stream = Guid.NewGuid();
        var pipeline = new PipelineDefinition(Guid.NewGuid(), "Other", "Source", "OtherTarget", [], "Buffer", stream);
        (string? Distributor, PipelineDefinition? Shared) Resolve(string? route, string source = "Source") =>
            SetupModel.ResolveRoute(route, source, ["Buffer"], id => id == pipeline.Id ? pipeline : null);

        Assert.Throws<ReplicationException>(() => Resolve(null));
        Assert.Throws<ReplicationException>(() => Resolve("new:Missing"));
        Assert.Throws<ReplicationException>(() => Resolve("share:" + Guid.NewGuid()));
        Assert.Throws<ReplicationException>(() => Resolve("share:" + pipeline.Id, "Unrelated"));
        Assert.Null(Resolve("direct").Distributor);
        Assert.Equal("Buffer", Resolve("new:Buffer").Distributor);
        Assert.Null(Resolve("new:Buffer").Shared);
        Assert.Equal(stream, Resolve("share:" + pipeline.Id).Shared!.EffectiveStreamId);
    }
}
