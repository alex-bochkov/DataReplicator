using DataReplicator.Replication;
using Npgsql;

namespace DataReplicator.Tests;

public sealed class AlertTests
{
    private static readonly DateTime Now = new(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
    private static readonly PipelineDefinition Pipeline = new(Guid.NewGuid(), "Orders", "sql", "pg", [], "stream");
    private static readonly AlertPolicy Defaults = new();
    private static readonly AlertSample Warning = new(Pipeline.Id, Pipeline.Name, "Target apply lag", "Warning", "Delayed");

    [Fact]
    public void IdleHeadIsSafeButAStuckWorkerOrBacklogIsNot()
    {
        var quiet = new PipelineView(PipelinePhase.Streaming, null, CaptureLag: TimeSpan.FromDays(5),
            RetentionMargin: TimeSpan.Zero, DistributionLag: TimeSpan.Zero, ApplyLag: TimeSpan.Zero)
        {
            Reader = new(Now), Apply = new(Now), Cdc = new(Now, true, TimeSpan.Zero, null, false, null, false)
        };
        Assert.DoesNotContain(AlertRules.Evaluate(Pipeline, quiet, Defaults, Now), s => s.Severity is not null);
        var stuck = quiet with { Reader = new(Now.AddSeconds(-180)), Apply = new(Now, PendingSinceUtc: Now.AddSeconds(-120)) };
        var signals = AlertRules.Evaluate(Pipeline, stuck, Defaults, Now);
        Assert.Contains(signals, s => s.Rule == "Reader heartbeat" && s.Severity == "Critical");
        Assert.Contains(signals, s => s.Rule == "Apply worker stalled" && s.Severity == "Warning");
        var loading = quiet with { Phase = PipelinePhase.Loading, Apply = new(Now.AddMinutes(-4)) };
        Assert.DoesNotContain(AlertRules.Evaluate(Pipeline, loading, Defaults, Now), s => s.Severity is not null);
        var delayed = quiet with { ApplyLag = TimeSpan.FromMinutes(5), BacklogSinceUtc = Now.AddMinutes(-15), Backlog = 3 };
        Assert.True(delayed.HasAlert);
        signals = AlertRules.Evaluate(Pipeline, delayed, Defaults, Now);
        Assert.Contains(signals, s => s.Rule == "Target apply lag" && s.Severity == "Critical");
        Assert.Contains(signals, s => s.Rule == "Distributor backlog" && s.Severity == "Critical");
        Assert.DoesNotContain(signals, s => s.Rule == "End-to-end lag" && s.Severity is not null);
        signals = AlertRules.Evaluate(Pipeline, delayed with { Paused = true }, Defaults, Now);
        Assert.DoesNotContain(signals, s => s.Rule == "Target apply lag");
    }

    [Fact]
    public void SharedSourceAndStreamFailuresAreReportedOnceAndAllTargetsKeepTheirOwnRules()
    {
        var issue = new PipelineView(PipelinePhase.Streaming, null, ApplyLag: TimeSpan.FromSeconds(60),
            CapacityBytes: 100, BacklogBytes: 95)
        {
            Reader = new(Now), Cdc = new(Now, true, TimeSpan.FromSeconds(190), null, false, null, false)
        };
        var signals = AlertRules.Evaluate(Pipeline, issue, Defaults, Now);
        Assert.Contains(signals, s => s.Rule == "CDC scan age" && s.Severity == "Critical");
        Assert.Contains(signals, s => s.Rule == "Distributor capacity" && s.Severity == "Critical");
        var other = AlertRules.Evaluate(Pipeline, issue, Defaults, Now, false, false);
        Assert.Equal("Target apply lag", Assert.Single(other, s => s.Severity is not null).Rule);
        signals = AlertRules.Evaluate(Pipeline, issue with { Cdc = new(Now, true, null, null, false, null, true) }, Defaults, Now);
        Assert.Contains(signals, s => s.Rule == "CDC monitoring unavailable" && s.Severity == "Warning");
        Assert.DoesNotContain(signals, s => s.Rule == "CDC scan age");
    }

    [Fact]
    public void DistributorConnectionFailureIsGroupedByAliasAndDoesNotPageEachSubscriber()
    {
        var failed = new PipelineView(PipelinePhase.Retrying, null, Error: "Distributor offline", CaptureError: "Offline")
        {
            Reader = new(Now), ReaderDistributorOffline = true, ApplyDistributorOffline = true, ApplyRetries = 4
        };
        var samples = AlertRules.Evaluate(Pipeline, failed, Defaults, Now);
        Assert.DoesNotContain(samples, s => s.Severity is not null);
        var incident = AlertRules.Distributor("warehouse", [failed, failed], Defaults);
        Assert.Equal("Warning", incident!.Severity);
        Assert.Contains("2", incident.Detail);
        Assert.Null(AlertRules.Distributor("warehouse", [new(PipelinePhase.Waiting, null)], Defaults));
        Assert.Null(AlertRules.Distributor("warehouse", [new(PipelinePhase.Streaming, null, DistributedThrough: "0x02")],
            Defaults)!.Severity);
    }

    [Fact]
    public void PolicyControlsSeverityAndRejectsInvalidRanges()
    {
        Defaults.Validate();
        Assert.Throws<ReplicationException>(() => (Defaults with { Retention = new(100, 101) }).Validate());
        Assert.Throws<ReplicationException>(() => (Defaults with { Capacity = new(90, 110) }).Validate());
        Assert.Throws<ReplicationException>(() => (Defaults with { Worker = new(90, 90) }).Validate());
        var settings = Defaults with { EndToEndLag = new(30, 45), TargetLag = new(120, 240) };
        var view = new PipelineView(PipelinePhase.Streaming, null, ApplyLag: TimeSpan.FromSeconds(35),
            DistributionLag: TimeSpan.FromSeconds(10));
        var alerts = AlertRules.Evaluate(Pipeline, view, settings, Now);
        var combined = Assert.Single(alerts, s => s.Severity is not null);
        Assert.Equal("End-to-end lag", combined.Rule);
        Assert.Equal("Critical", combined.Severity);
        Assert.Equal("Warning", AlertSample.Scheduler(TimeSpan.FromSeconds(15), settings).Severity);
        Assert.Equal("Critical", Defaults.Retention.Level(1800, descending: true));
    }

    [Fact]
    public void BreachEscalationReminderAndRecoveryUseIndependentTimers()
    {
        AlertState? state = new(Now);
        string? Observe(int second, string? severity, bool ack = false, bool snooze = false)
        {
            var result = state!.Observe(Warning with { Severity = severity }, Defaults, Now.AddSeconds(second), ack, snooze);
            state = result.Next;
            return result.Transition;
        }
        Assert.Null(Observe(0, "Warning"));
        Assert.Null(Observe(14, "Warning"));
        Assert.Equal("Opened", Observe(15, "Warning"));
        Assert.Null(Observe(16, "Critical"));
        Assert.Equal("Escalated", Observe(31, "Critical", ack: true));
        Assert.Null(Observe(32, "Warning"));
        Assert.Null(Observe(60, "Critical"));
        Assert.Null(Observe(3631, "Critical", ack: true));
        Assert.Null(Observe(3632, "Critical", snooze: true));
        Assert.Equal("Reminder", Observe(3633, "Critical"));
        Assert.Null(Observe(3640, null));
        Assert.Null(Observe(3669, "Warning"));
        Assert.Null(Observe(3670, null));
        Assert.Equal("Recovered", Observe(3700, null));
    }

    [Fact]
    public void IntegrityIsImmediateAndConnectionFailureUsesRetryOrDurationThreshold()
    {
        var failure = new PipelineView(PipelinePhase.Retrying, null) { ApplyIntegrityFailure = true };
        var integrity = Assert.Single(AlertRules.Evaluate(Pipeline, failure, Defaults, Now), s => s.Severity is not null);
        var result = new AlertState(Now).Observe(integrity, Defaults, Now, false, false);
        Assert.Equal("Opened", result.Transition);
        Assert.Equal("Critical", result.Next!.Severity);
        var samples = AlertRules.Evaluate(Pipeline, failure with { ApplyIntegrityFailure = false }, Defaults, Now);
        var connection = Assert.Single(samples, s => s.Severity is not null);
        Assert.Null(new AlertState(Now).Observe(connection, Defaults, Now.AddSeconds(59), false, false).Transition);
        Assert.Equal("Opened", new AlertState(Now).Observe(connection, Defaults, Now.AddSeconds(60), false, false).Transition);
        var retries = failure with { ApplyIntegrityFailure = false, ApplyRetries = 10 };
        var retry = Assert.Single(AlertRules.Evaluate(Pipeline, retries, Defaults, Now), s => s.Severity is not null);
        Assert.Equal("Critical", new AlertState(Now).Observe(retry, Defaults, Now, false, false).Next!.Severity);
    }
}

public sealed class AlertIntegrationTests
{
    public static bool Configured => RuntimeIntegrationTests.Configured;
    private static readonly ReplicationOptions Settings = new()
    {
        Alerts = new() { SustainSeconds = 5, RecoverySeconds = 10 },
        Notifications = new() { WebhookEnabled = true, WebhookUrl = "https://receiver.invalid/test" },
        NotificationRevision = Guid.NewGuid()
    };

    private static async Task Prepare(NpgsqlConnection db, CancellationToken token)
    {
        await using var create = new NpgsqlCommand("""
            CREATE SCHEMA data_replicator_control;
            CREATE TABLE data_replicator_control.catalog(singleton boolean,revision bigint);
            INSERT INTO data_replicator_control.catalog VALUES(true,1);
            """, db);
        await create.ExecuteNonQueryAsync(token);
        await ClusterRuntime.EnsureAsync(db, token);
        await ClusterRuntime.EnsureAsync(db, token);
    }

    private static async Task Evaluate(NpgsqlConnection db, DateTime now, CancellationToken token, params AlertSample[] samples)
    {
        await using var tx = await db.BeginTransactionAsync(token);
        await AlertStore.EvaluateAsync(db, tx, Settings, samples, now, token);
        await tx.CommitAsync(token);
    }

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task OneClaimPerTransitionAcrossTakeoverRetryAndConfirmedRecovery() =>
        RuntimeIntegrationTests.WithDatabase(async (db, connection, token) =>
        {
            await Prepare(db, token);
            await using var standby = new NpgsqlConnection(connection);
            await standby.OpenAsync(token);
            var sample = new AlertSample(Guid.NewGuid(), "Orders", "Target apply lag", "Warning", "Delayed");
            var now = DateTime.UtcNow;
            await Evaluate(db, now, token, sample);
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token));
            await Evaluate(standby, now.AddSeconds(5), token, sample);
            await Evaluate(db, now.AddSeconds(6), token, sample);
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 1, Settings, false, token));
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 2, Settings, true, token));
            var claims = await Task.WhenAll(NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token),
                NotificationDispatcher.ClaimAsync(standby, 1, Settings, true, token));
            var opened = Assert.Single(claims, c => c is not null)!;
            Assert.Equal("Opened", opened.Message.Transition);
            await NotificationDispatcher.CompleteAsync(db, opened, false, token);
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token));
            await using var due = new NpgsqlCommand("UPDATE data_replicator_control.deliveries SET due_at=now()", db);
            await due.ExecuteNonQueryAsync(token);
            var retry = await NotificationDispatcher.ClaimAsync(standby, 1, Settings, true, token);
            Assert.Equal(opened.Message.EventId, retry!.Message.EventId);
            Assert.Equal(2, retry.Attempt);
            await NotificationDispatcher.CompleteAsync(standby, retry, true, token);
            var critical = sample with { Severity = "Critical" };
            await Evaluate(standby, now.AddSeconds(10), token, critical);
            await Evaluate(db, now.AddSeconds(15), token, critical);
            var escalated = await NotificationDispatcher.ClaimAsync(standby, 1, Settings, true, token);
            Assert.Equal("Escalated", escalated!.Message.Transition);
            Assert.Equal(opened.Message.IncidentId, escalated.Message.IncidentId);
            await NotificationDispatcher.CompleteAsync(db, escalated, true, token);
            var healthy = sample with { Severity = null };
            await Evaluate(db, now.AddSeconds(20), token, healthy);
            await Evaluate(db, now.AddSeconds(25), token); // no data interrupts recovery
            await Evaluate(standby, now.AddSeconds(30), token, healthy);
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token));
            await Evaluate(standby, now.AddSeconds(40), token, healthy);
            var recovered = await NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token);
            Assert.Equal("Recovered", recovered!.Message.Transition);
            Assert.Equal(opened.Message.IncidentId, recovered.Message.IncidentId);
            await NotificationDispatcher.CompleteAsync(db, recovered, true, token);
            await Evaluate(db, now.AddSeconds(50), token, healthy);
            Assert.Null(await NotificationDispatcher.ClaimAsync(standby, 1, Settings, true, token));
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task ReconfiguredChannelsCannotReceiveOlderEvents() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            await Prepare(db, token);
            var sample = new AlertSample(Guid.NewGuid(), "Orders", "Integrity", "Critical", "Check history", true);
            await Evaluate(db, DateTime.UtcNow, token, sample);
            var replacement = Settings with { NotificationRevision = Guid.NewGuid() };
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 1, replacement, true, token));
            await using var read = new NpgsqlCommand("SELECT status FROM data_replicator_control.deliveries", db);
            Assert.Equal("Cancelled", await read.ExecuteScalarAsync(token));
        });

    [Fact(Skip = "Requires disposable PostgreSQL", SkipUnless = nameof(Configured))]
    public Task SnoozedOrUnconfirmedDeliveriesAreNotReplayedAfterFailure() =>
        RuntimeIntegrationTests.WithDatabase(async (db, _, token) =>
        {
            await Prepare(db, token);
            var sample = new AlertSample(Guid.NewGuid(), "Orders", "Integrity", "Critical", "Check history", true);
            var now = DateTime.UtcNow;
            await Evaluate(db, now, token, sample);
            await using var snooze = new NpgsqlCommand("""
                UPDATE data_replicator_control.incidents SET snoozed_until=now()+interval '1 minute'
                """, db);
            await snooze.ExecuteNonQueryAsync(token);
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token));
            snooze.CommandText = "UPDATE data_replicator_control.incidents SET snoozed_until=now()-interval '1 minute'";
            await snooze.ExecuteNonQueryAsync(token);
            Assert.NotNull(await NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token));
            snooze.CommandText = "UPDATE data_replicator_control.deliveries SET updated_at=now()-interval '2 minutes'";
            await snooze.ExecuteNonQueryAsync(token);
            Assert.Null(await NotificationDispatcher.ClaimAsync(db, 1, Settings, true, token));
            snooze.CommandText = "SELECT status FROM data_replicator_control.deliveries";
            Assert.Equal("Unconfirmed", await snooze.ExecuteScalarAsync(token));
        });
}
