using DataReplicator.Replication;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class CapacityTests
{
    private static readonly DateTime Now = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly RetentionPins Clear = new(Now, Now, 1, 0, []);
    private static readonly PipelineDefinition Pipeline = new(Guid.NewGuid(), "orders", "source", "target", [], "dist");

    [Fact]
    public void IntakeAndGrowthUseDifferentNumeratorsAndStayBounded()
    {
        var tracker = new CapacityTracker(TimeProvider.System);
        CapacityForecast At(int second, long used) =>
            tracker.Measure(Now.AddSeconds(second), used, 100_000, 24, null, Clear);
        Assert.Null(At(0, 0).IngressPerSecond);
        Assert.Null(At(1, 1000).UntilFull);
        At(2, 0);
        Assert.Null(At(29, 2000).RetentionBytes);
        var initial = At(30, 1500);
        Assert.Equal(100, initial.IngressPerSecond);
        Assert.Equal(50, initial.NetPerSecond);
        Assert.Equal(TimeSpan.FromSeconds(1970), initial.UntilFull);
        Assert.Equal(8640000, initial.RetentionBytes);
        Assert.Equal(8641500, initial.OutageBytes);
        Assert.True(initial.RetentionRisk);
        Assert.Equal(Now.AddDays(1), initial.OldestEligibleUtc);

        for (var n = 31; n <= 700; ++n) At(n, 1500);
        var idle = At(701, 1500);
        Assert.InRange(idle.SampleDuration.TotalSeconds, 300, 305);
        Assert.Equal(0, idle.IngressPerSecond);
        Assert.Null(idle.UntilFull);
        Assert.False(idle.RetentionRisk);
        Assert.True(At(702, 100).NetPerSecond < 0);
        Assert.Null(At(703, 100).UntilFull);
        Assert.Null(At(1100, 100).NetPerSecond); // gap
        Assert.Null(At(1090, 100).IngressPerSecond); // clock adjustment
    }

    [Fact]
    public void PressureHasHysteresisAndDetectsAnOversizedRecordBeforeQuotaFills()
    {
        var tracker = new CapacityTracker(TimeProvider.System);
        CapacityForecast At(int percent, long? required = null) =>
            tracker.Measure(Now, percent, 100, 0, required, Clear);
        Assert.False(At(94).Throttled);
        Assert.True(At(95).Throttled);
        Assert.True(At(94).Throttled);
        Assert.False(At(90).Throttled);
        Assert.True(At(100).Blocked);
        Assert.Equal(0, At(110).Free);
        Assert.True(At(20, 81).Blocked);
        Assert.False(At(20, 80).Blocked);
        Assert.Equal(TimeSpan.Zero, At(0, 101).UntilFull);
    }

    [Fact]
    public void RetryHintOnlyShrinksTheWindowAtTheSameCheckpoint()
    {
        static Position At(int value) => new(new Lsn(Convert.FromHexString(value.ToString("X20"))), null);
        var window = new CdcWindow(At(5), Now, At(5), [new(At(2), []), new(At(3), [])],
            new Dictionary<string, Lsn>(), []);
        var budget = new StreamBudget();
        var start = At(1).Lsn;
        Assert.True(budget.Reject(start, window, new(125, 2))); // final watermark cannot fit
        Assert.Equal(At(3).Lsn, budget.ReadLimit(start, 1).Ceiling);
        Assert.Equal(start, budget.ReadLimit(start, 0).Ceiling);
        Assert.Null(budget.ReadLimit(At(2).Lsn, 1).Ceiling);
        Assert.False(budget.Reject(start, window, new(125, 0)));
        Assert.Equal(start, budget.ReadLimit(start, 124).Ceiling);
        Assert.Equal(125, budget.ReadLimit(start, 124).Required);
        Assert.Null(budget.ReadLimit(start, 125).Ceiling);
        Assert.Null(budget.ReadLimit(start, 125).Required);
    }

    [Fact]
    public void CapacityForecastAndPressureEscalateOneIncidentPerStream()
    {
        var settings = new AlertPolicy { TimeToCapacity = new(1000, 200) };
        settings.Validate();
        Assert.Throws<ReplicationException>(() => (settings with { TimeToCapacity = new(100, 200) }).Validate());
        var view = new PipelineView(PipelinePhase.Streaming, null, CapacityBytes: 1000, BacklogBytes: 100);
        var forecast = new CapacityForecast(Now, 1000, 100, 0, Clear, false, null,
            TimeSpan.FromMinutes(1), 1, 1);
        AlertSample Sample(CapacityForecast value) => Assert.Single(
            AlertRules.Evaluate(Pipeline, view with { Forecast = value }, settings, Now),
            item => item.Rule == "Distributor capacity");
        Assert.Equal("Warning", Sample(forecast).Severity);
        Assert.Equal("Critical", Sample(forecast with { NetPerSecond = 5 }).Severity);
        Assert.Null(Sample(forecast with { NetPerSecond = -1 }).Severity);
        Assert.Equal("Warning", Sample(forecast with { NetPerSecond = 0, RetentionHours = 1 }).Severity);
        var blocked = Sample(forecast with { RequiredBytes = 901 });
        Assert.Equal("Critical", blocked.Severity);
        Assert.True(blocked.Immediate);
        Assert.DoesNotContain(AlertRules.Evaluate(Pipeline, view with { Forecast = forecast },
            settings, Now, streamOwner: false), sample => sample.Rule == "Distributor capacity");
        Assert.DoesNotContain(AlertRules.Evaluate(Pipeline, view with { Forecast = forecast, ReaderDistributorOffline = true },
            settings, Now), sample => sample.Rule == "Distributor capacity");
    }
}

public sealed partial class ReplicationIntegrationTests
{
    private static async Task VerifyBackpressureAsync(SqlConnection source, NpgsqlConnection db,
        PipelineDefinition pipeline, ReplicationOptions settings, CancellationToken token)
    {
        var previous = (await new PostgresDistributor(db, pipeline).ReadAsync(token))!;
        var isolated = pipeline with { Id = Guid.NewGuid(), StreamId = null };
        var queue = new PostgresDistributor(db, isolated);
        var second = isolated with { Id = Guid.NewGuid(), StreamId = isolated.Id };
        var paused = new PostgresDistributor(db, second);
        await queue.RegisterAsync(previous.Schema, source.Database, previous.Captured, token);
        await paused.RegisterAsync(previous.Schema, source.Database, previous.Captured, token);
        var options = Options.Create(settings with { DistributorLimitMiB = 1, RetentionHours = 0 });
        using var connections = new DatabaseConnections(options);
        var publisher = new ReplicationEngine(connections, options, NullLogger<ReplicationEngine>.Instance);
        var run = new PipelineRun(isolated);
        async Task Publish()
        {
            while (await publisher.CaptureAsync(isolated, run, token)) { }
        }

        // Two individually admissible transactions exceed one MiB as a pair.
        // Only the disposable fixture writer has permission to insert rows.
        await ExecuteAsync(source, """
            INSERT INTO dbo.Parent (Id,Label)
                SELECT 10000+value,REPLICATE(NCHAR(9731),80) FROM GENERATE_SERIES(1,2400);
            INSERT INTO dbo.Parent (Id,Label)
                SELECT 20000+value,REPLICATE(NCHAR(9731),80) FROM GENERATE_SERIES(1,2400);
            """, token);
        await WaitForCaptureAsync(source, 22400, token);
        async Task<Lsn> Commit(int id)
        {
            await using var sql = new SqlCommand(
                "SELECT __$start_lsn FROM cdc.dbo_Parent_CT WHERE Id=@id AND __$operation=2", source);
            sql.Parameters.AddWithValue("id", id);
            return new Lsn(Assert.IsType<byte[]>(await sql.ExecuteScalarAsync(token)));
        }
        var first = await Commit(12400);
        var last = await Commit(22400);
        await Publish();
        var blocked = (await queue.ReadAsync(token))!;
        Assert.Equal(first, blocked.Captured.Lsn);
        Assert.InRange(blocked.Bytes, 524289, 1048576);
        Assert.True(run.View.Forecast!.Blocked);
        Assert.True(run.View.Forecast.RequiredBytes > run.View.Forecast.Free);
        await Publish(); // probe the source without admitting another payload
        Assert.Equal(first, (await queue.ReadAsync(token))!.Captured.Lsn);
        Assert.Null(run.View.CaptureError);
        Assert.NotNull(run.View.CaptureHead);
        var pins = await RetentionPins.ReadAsync(db, isolated.Id, DateTime.UtcNow, token);
        Assert.Equal(2, pins.Enabled);
        Assert.Equal(2, pins.Blocked);
        Assert.NotNull(pins.OldestUtc);
        await queue.AcknowledgeAsync(blocked.Captured, token);
        await Publish();
        Assert.Equal(blocked.Bytes, (await queue.ReadAsync(token))!.Bytes);
        pins = await RetentionPins.ReadAsync(db, isolated.Id, DateTime.UtcNow, token);
        Assert.Equal(second.Id, Assert.Single(pins.Subscribers));
        await paused.AcknowledgeAsync(blocked.Captured, token);
        Assert.Equal(0, await queue.PruneAsync(24, token)); // minimum age remains mandatory
        await Publish();
        var resumed = (await queue.ReadAsync(token))!;
        Assert.Equal(first, resumed.Floor);
        Assert.True(resumed.Captured.Lsn >= last);
        Assert.InRange(resumed.Bytes, 524289, 1048576);
        Assert.False(run.View.Forecast!.Blocked);
    }
}
