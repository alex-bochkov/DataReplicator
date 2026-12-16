using Npgsql;

namespace DataReplicator.Replication;

// This loop and the delivery queue have their own connections and deadlines.
// A slow notification service must not delay CDC, apply, or scheduler failover.
internal sealed class AlertMonitor(ControlPlane control, PipelineCatalog catalog, PipelineWorker worker,
    ILogger<AlertMonitor> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (control.IsManaged && control.Ready)
                {
                    using var limit = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                    limit.CancelAfter(TimeSpan.FromSeconds(10));
                    await CheckAsync(limit.Token);
                }
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning("Alert evaluation failed ({Type}).", e.GetType().Name);
            }
            await Task.Delay(TimeSpan.FromSeconds(control.IsManaged && control.Ready ? 5 : 1), stoppingToken);
        }
    }

    private async Task CheckAsync(CancellationToken token)
    {
        await using var db = await control.OpenControlConnectionAsync(token);
        await using var tx = await db.BeginTransactionAsync(token);
        await using var read = new NpgsqlCommand("""
            SELECT now(), now()-scheduler_at, coalesce(evaluated_at > now()-interval '15 seconds',false)
            FROM data_replicator_control.monitor WHERE singleton
            """, db, tx);
        DateTime now;
        TimeSpan age;
        bool recent;
        await using (var row = await read.ExecuteReaderAsync(token))
        {
            if (!await row.ReadAsync(token)) throw new ReplicationException("No scheduler heartbeat record.");
            now = row.GetDateTime(0);
            age = row.GetTimeSpan(1);
            recent = row.GetBoolean(2);
        }

        var (revision, settings) = control.MonitoringSettings;
        // A standby can report a stalled scheduler. It cannot use stale
        // replicated views to open or resolve any pipeline-level incidents.
        var scheduler = AlertSample.Scheduler(age, settings.Alerts);
        if (control.AllowWork && (worker.IsLeader || scheduler.Severity is not null))
        {
            await using var claim = new NpgsqlCommand("""
                SELECT pg_try_advisory_xact_lock(4452968787691197278)
                """, db, tx);
            if (await claim.ExecuteScalarAsync(token) is true && await AlertStore.CurrentAsync(db, tx, revision, token))
            {
                await using var durable = new NpgsqlCommand("SET LOCAL synchronous_commit = on", db, tx);
                await durable.ExecuteNonQueryAsync(token);
                var samples = new List<AlertSample> { scheduler };
                await using var nodes = new NpgsqlCommand("""
                    SELECT node_id,host,enabled,now()-last_seen FROM data_replicator_control.nodes
                    """, db, tx);
                await using (var rows = await nodes.ExecuteReaderAsync(token))
                {
                    while (await rows.ReadAsync(token))
                    {
                        var elapsed = rows.GetTimeSpan(3).TotalSeconds;
                        samples.Add(new(Guid.Empty, rows.GetString(1), $"Service heartbeat {rows.GetGuid(0):N}",
                            rows.GetBoolean(2) ? settings.Alerts.Application.Level(elapsed) : null,
                            $"Service node last reported {elapsed:N0} seconds ago. Check the service and control database connection.", true));
                    }
                }
                if (scheduler.Severity is null && worker.IsLeader && worker.IsHealthy)
                {
                    var sources = new HashSet<string>(StringComparer.Ordinal);
                    var pipelines = catalog.All;
                    var publishers = pipelines.Where(p => p.Distributor is not null)
                        .DistinctBy(p => p.EffectiveStreamId).ToDictionary(p => p.EffectiveStreamId);
                    var distributors = new Dictionary<string, List<PipelineView>>(StringComparer.Ordinal);
                    // Worker times and probe times are from the same host.
                    var sampleTime = DateTime.UtcNow;
                    foreach (var p in pipelines)
                    {
                        var first = publishers.GetValueOrDefault(p.EffectiveStreamId);
                        var view = worker.LocalView(p, first);
                        samples.AddRange(AlertRules.Evaluate(p, view, settings.Alerts, sampleTime,
                            sources.Add(p.Source), p.Distributor is null || first?.Id == p.Id));
                        if (p.Distributor is not { } alias) continue;
                        if (!distributors.TryGetValue(alias, out var members))
                            distributors[alias] = members = [];
                        members.Add(view);
                    }
                    foreach (var (alias, members) in distributors)
                        if (AlertRules.Distributor(alias, members, settings.Alerts) is { } outage) samples.Add(outage);
                }
                if (!recent) // Monitoring itself missed several sweeps. Require fresh confirmation.
                    await AlertStore.EvaluateAsync(db, tx, settings, [], now, token);
                await AlertStore.EvaluateAsync(db, tx, settings, samples, now, token);
                await using var stamp = new NpgsqlCommand(
                    "UPDATE data_replicator_control.monitor SET evaluated_at=now() WHERE singleton", db, tx);
                await stamp.ExecuteNonQueryAsync(token);
                recent = true;
            }
        }

        await using var active = new NpgsqlCommand("""
            SELECT EXISTS(SELECT FROM data_replicator_control.incidents
                WHERE opened_at IS NOT NULL AND closed_at IS NULL)
            """, db, tx);
        bool open = await active.ExecuteScalarAsync(token) is true;
        await tx.CommitAsync(token);
        worker.RecordEvaluation(recent, open);
    }
}
