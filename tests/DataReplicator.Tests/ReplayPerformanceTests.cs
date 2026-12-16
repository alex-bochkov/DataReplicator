using DataReplicator.Replication;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class ReplayPerformanceTests
{
    [Theory]
    [InlineData(EndpointKind.Target, "", 32)]
    [InlineData(EndpointKind.Target, "Max Auto Prepare=0", 0)]
    [InlineData(EndpointKind.Target, "MaxAutoPrepare=7", 7)]
    [InlineData(EndpointKind.Target, "Pooling=false", 0)]
    [InlineData(EndpointKind.Distributor, "", 0)]
    public void OnlyDefaultTargetPoolsEnablePlanReuse(EndpointKind kind, string extra, int expected)
    {
        var connection = DatabaseConnections.PoolConnection(kind, $"Host=localhost;Database=db;{extra}", 60);
        Assert.Equal(expected, new NpgsqlConnectionStringBuilder(connection).MaxAutoPrepare);
    }

    [Fact]
    public void ShortTargetOutagesProbeForRecoveryWhenBacklogged()
    {
        var view = new PipelineView(PipelinePhase.Retrying, null, Backlog: 10) { ApplyRetries = 6 };
        Assert.Equal(4, PipelineWorker.ApplyDelay(2, view).TotalSeconds);
        Assert.Equal(30, PipelineWorker.ApplyDelay(2, view with { ApplyRetries = 9 }).TotalSeconds);
        Assert.Equal(30, PipelineWorker.ApplyDelay(2, view with { Backlog = 0 }).TotalSeconds);
        Assert.Equal(30, PipelineWorker.ApplyDelay(2, view with { ApplyIntegrityFailure = true }).TotalSeconds);
        Assert.Equal(30, PipelineWorker.ApplyDelay(2, view with { ApplyDistributorOffline = true }).TotalSeconds);
        Assert.Equal(120, PipelineWorker.ApplyDelay(120, view).TotalSeconds);
    }
}
