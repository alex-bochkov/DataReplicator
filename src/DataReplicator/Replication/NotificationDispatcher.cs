using System.Text.Json;
using Npgsql;

namespace DataReplicator.Replication;

internal sealed class NotificationDispatcher(ControlPlane control, PipelineWorker worker, NotificationSender sender,
    ILogger<NotificationDispatcher> logger) : BackgroundService
{
    internal sealed record Delivery(NotificationMessage Message, string Channel, int Attempt);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (control.IsManaged && control.AllowWork)
                {
                    Delivery? delivery;
                    var (revision, settings) = control.MonitoringSettings;
                    await using (var db = await control.OpenControlConnectionAsync(stoppingToken))
                        delivery = await ClaimAsync(db, revision, settings, worker.IsLeader, stoppingToken);
                    if (delivery is not null)
                    {
                        var success = false;
                        try
                        {
                            await sender.SendAsync(settings.Notifications, delivery.Channel, delivery.Message, stoppingToken);
                            success = true;
                        }
                        catch (Exception e) when (!stoppingToken.IsCancellationRequested)
                        {
                            logger.LogWarning("Notification {Id} failed ({Type}).", delivery.Message.EventId, e.GetType().Name);
                        }

                        await using var result = await control.OpenControlConnectionAsync(stoppingToken);
                        await CompleteAsync(result, delivery, success, stoppingToken);
                        continue;
                    }
                }
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                logger.LogWarning("Notification queue unavailable ({Type}).", e.GetType().Name);
            }
            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }

    // Commit the claim before attempting a send. After a crash the receiver
    // might already have accepted it. Surface such an event as Unconfirmed
    // instead of automatically duplicating it on the next leader.
    internal static async Task<Delivery?> ClaimAsync(NpgsqlConnection db, long revision, ReplicationOptions settings,
        bool leader, CancellationToken token)
    {
        await using var tx = await db.BeginTransactionAsync(token);
        if (!await AlertStore.CurrentAsync(db, tx, revision, token)) return null;
        await using var expire = new NpgsqlCommand("""
            SET LOCAL synchronous_commit = on;
            UPDATE data_replicator_control.deliveries SET status='Unconfirmed', updated_at=now()
            WHERE status='Sending' AND updated_at < now()-interval '1 minute';
            """, db, tx);
        await expire.ExecuteNonQueryAsync(token);
        await using var cmd = new NpgsqlCommand("""
            WITH candidate AS (
                SELECT d.event_id FROM data_replicator_control.deliveries d
                JOIN data_replicator_control.incidents i ON i.id=d.incident_id
                WHERE d.status IN ('Queued','Retry') AND d.due_at<=now()
                  AND ($1 OR (i.rule='Scheduler heartbeat' AND
                       EXISTS (SELECT FROM data_replicator_control.monitor WHERE scheduler_at <= now()-$5*interval '1 second')))
                  AND (i.snoozed_until IS NULL OR i.snoozed_until<=now())
                  AND NOT EXISTS (SELECT FROM data_replicator_control.deliveries prior
                      WHERE prior.incident_id=d.incident_id AND prior.channel=d.channel
                        AND prior.sequence<d.sequence AND prior.status IN ('Sending','Queued','Retry'))
                ORDER BY d.due_at, d.sequence LIMIT 1 FOR UPDATE OF d,i SKIP LOCKED
            )
            UPDATE data_replicator_control.deliveries d SET attempts=attempts+1,updated_at=now(),
                status=CASE WHEN d.configuration=$2 AND
                    (CASE WHEN channel='Email' THEN $3 ELSE $4 END) THEN 'Sending' ELSE 'Cancelled' END
            FROM candidate WHERE d.event_id=candidate.event_id
            RETURNING d.message::text, d.channel, d.attempts, d.status
            """, db, tx);
        cmd.Parameters.AddWithValue(leader);
        cmd.Parameters.AddWithValue(settings.NotificationRevision);
        cmd.Parameters.AddWithValue(settings.Notifications.EmailEnabled);
        cmd.Parameters.AddWithValue(settings.Notifications.WebhookEnabled);
        cmd.Parameters.AddWithValue(settings.Alerts.Scheduler.Warning);
        Delivery? delivery = null;
        await using (var row = await cmd.ExecuteReaderAsync(token))
        {
            if (await row.ReadAsync(token) && row.GetString(3) == "Sending")
                delivery = new(JsonSerializer.Deserialize<NotificationMessage>(row.GetString(0))!, row.GetString(1), row.GetInt32(2));
        }
        await tx.CommitAsync(token);
        return delivery;
    }

    internal static async Task CompleteAsync(NpgsqlConnection db, Delivery delivery, bool success, CancellationToken token)
    {
        await using var cmd = new NpgsqlCommand("""
            UPDATE data_replicator_control.deliveries AS d SET
                status=CASE WHEN $3 THEN 'Sent'
                    WHEN EXISTS(SELECT FROM data_replicator_control.deliveries later WHERE later.incident_id=d.incident_id
                        AND later.channel=d.channel AND later.sequence>d.sequence) THEN 'Superseded'
                    WHEN attempts>=6 THEN 'Failed' ELSE 'Retry' END,
                updated_at=now(),due_at=now()+$4*interval '1 second'
            WHERE event_id=$1 AND attempts=$2 AND status='Sending'
            """, db);
        cmd.Parameters.AddWithValue(delivery.Message.EventId);
        cmd.Parameters.AddWithValue(delivery.Attempt);
        cmd.Parameters.AddWithValue(success);
        cmd.Parameters.AddWithValue(30 * (1 << (delivery.Attempt - 1)));
        await cmd.ExecuteNonQueryAsync(token);
    }
}
