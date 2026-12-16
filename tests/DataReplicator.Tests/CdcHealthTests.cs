using DataReplicator.Replication;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using static DataReplicator.Replication.CdcHealthMonitor;

namespace DataReplicator.Tests;

public sealed class CdcHealthTests
{
    private static readonly DateTime Now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Source = Now.AddHours(-7);

    [Fact]
    public void IdleScansCountAsProgressButFrozenScansAge()
    {
        var tracker = new ScanTracker();
        var idle = new Scan(12, Source.AddHours(-2), Source.AddHours(-2), 7, null, 0);
        var first = tracker.Observe(Now, Source, idle, 900, 0, null, null, idle.End);
        Assert.Equal(TimeSpan.Zero, first.ScanAge);
        Assert.Null(first.CaptureLatency);
        var next = idle with { EmptyCount = 8 };
        var quiet = tracker.Observe(Now.AddMinutes(1), Source.AddMinutes(1), next, 900, 0, null, null, next.End);
        Assert.Equal(TimeSpan.Zero, quiet.ScanAge);
        Assert.False(quiet.HasErrors);
        var frozen = tracker.Observe(Now.AddMinutes(5), Source.AddMinutes(5), next, 900, 0, null, null, next.End);
        Assert.Equal(TimeSpan.FromMinutes(4), frozen.ScanAge);
        Assert.Null(frozen.CaptureLatency);
    }

    [Fact]
    public void EmptyDmvAfterRestartAgesUntilNewScanAppears()
    {
        var tracker = new ScanTracker();
        var none = new Scan(null, null, null, 0, null, 0);
        tracker.Observe(Now, Source, none, null, 0, null, null, null);
        var stopped = tracker.Observe(Now.AddMinutes(2), Source.AddMinutes(2), none, null, 0, null, null, null);
        Assert.Equal(TimeSpan.FromMinutes(2), stopped.ScanAge);
        Assert.False(stopped.Unavailable);
        var scan = new Scan(1, Source.AddMinutes(2), null, 0, "lsn", 10);
        var active = tracker.Observe(Now.AddMinutes(3), Source.AddMinutes(3), scan, 0, 0, null, null, null);
        Assert.Equal(TimeSpan.Zero, active.ScanAge);
        Assert.Null(active.CaptureLatency);
        var moving = tracker.Observe(Now.AddMinutes(5), Source.AddMinutes(5),
            scan with { Records = 100 }, 0, 0, null, null, null);
        Assert.Equal(TimeSpan.Zero, moving.ScanAge);
    }

    [Fact]
    public void CompletedScanUsesSourceClockAndClearsHistoricalErrors()
    {
        var tracker = new ScanTracker();
        var scan = new Scan(2, Source.AddSeconds(-60), Source.AddSeconds(-10), 0, "lsn", 3);
        var failed = tracker.Observe(Now, Source, scan, 5, 1, Source.AddSeconds(-30), 22859, null);
        Assert.True(failed.HasErrors);
        Assert.Contains("22859", failed.Issue);
        Assert.Null(failed.CaptureLatency);
        var next = scan with { Id = 3, End = Source.AddSeconds(5) };
        var healthy = tracker.Observe(Now.AddSeconds(15), Source.AddSeconds(15), next, 4, 0,
            Source.AddSeconds(-30), 22859, next.End);
        Assert.False(healthy.HasErrors);
        Assert.Equal(TimeSpan.FromSeconds(10), healthy.ScanAge);
        Assert.Equal(TimeSpan.FromSeconds(4), healthy.CaptureLatency);
        var newError = tracker.Observe(Now.AddSeconds(30), Source.AddSeconds(30), next, 4, 0,
            Source.AddSeconds(20), 22859, next.End);
        Assert.True(newError.HasErrors);
    }

    [Fact]
    public async Task FailedProbeIsSanitizedAndDistinctFromDisabledCapture()
    {
        using var connections = new DatabaseConnections(Options.Create(new ReplicationOptions()));
        var result = await new CdcHealthMonitor(connections).ProbeAsync("private", new(), TestContext.Current.CancellationToken);
        Assert.True(result.Unavailable);
        Assert.Null(result.Enabled);
        Assert.Null(result.ScanAge);
        Assert.False(result.HasErrors);
        Assert.DoesNotContain("private", result.Issue);
    }
}

public sealed partial class ReplicationIntegrationTests
{
    [Fact(Skip = "Set DR_TEST_SQLSERVER and DR_TEST_POSTGRES to disposable database servers.",
        SkipUnless = nameof(DatabasesConfigured))]
    public async Task NativeCdcHealthIdentifiesDisabledCaptureAndReadsScanMetadata()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        var name = "dr_probe_" + Guid.NewGuid().ToString("N");
        var login = Identifiers.Sql(name + "_reader");
        var password = "Demo!" + Guid.NewGuid().ToString("N") + "8z";
        var master = new SqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DR_TEST_SQLSERVER"))
            { InitialCatalog = "master", Pooling = false };
        var source = new SqlConnectionStringBuilder(master.ConnectionString) { InitialCatalog = name };
        await using var admin = new SqlConnection(master.ConnectionString);
        await admin.OpenAsync(token);
        await ExecuteAsync(admin, $"CREATE DATABASE {Identifiers.Sql(name)}", token);
        try
        {
            await ExecuteAsync(admin, $"CREATE LOGIN {login} WITH PASSWORD = '{password}'", token);
            await using var db = new SqlConnection(source.ConnectionString);
            await db.OpenAsync(token);
            await ExecuteAsync(db, $"CREATE USER {login} FOR LOGIN {login}", token);
            var reader = new SqlConnectionStringBuilder(source.ConnectionString)
            {
                UserID = name + "_reader", Password = password, IntegratedSecurity = false
            };
            using var connections = new DatabaseConnections(Options.Create(new ReplicationOptions
            {
                Sources = new() { ["sql"] = reader.ConnectionString }
            }));
            var monitor = new CdcHealthMonitor(connections);
            var tracker = new ScanTracker();
            var disabled = await monitor.ProbeAsync("sql", tracker, token);
            Assert.False(disabled.Enabled);
            Assert.False(disabled.Unavailable);

            await ExecuteAsync(db, "EXEC sys.sp_cdc_enable_db", token);
            var denied = await monitor.ProbeAsync("sql", tracker, token);
            Assert.True(denied.Enabled);
            Assert.True(denied.Unavailable, denied.Issue);
            Assert.False(denied.HasErrors);
            Assert.DoesNotContain(name, denied.Issue);

            await ExecuteAsync(db, $"GRANT VIEW DATABASE STATE TO {login}", token);
            var enabled = await monitor.ProbeAsync("sql", tracker, token);
            Assert.True(enabled.Enabled);
            Assert.False(enabled.Unavailable, enabled.Issue);
            Assert.NotNull(enabled.ScanAge);
            Assert.False(enabled.HasErrors);
        }
        finally
        {
            await ExecuteAsync(admin, $"DROP DATABASE {Identifiers.Sql(name)}", CancellationToken.None);
            await ExecuteAsync(admin,
                $"IF EXISTS (SELECT 1 FROM sys.server_principals WHERE name=N'{name}_reader') DROP LOGIN {login}",
                CancellationToken.None);
        }
    }
}
