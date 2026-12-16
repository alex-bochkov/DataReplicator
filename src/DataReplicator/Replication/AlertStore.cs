using System.Text.Json;
using Npgsql;

namespace DataReplicator.Replication;

public sealed class AlertStore(ControlPlane control)
{
    internal const string Ddl = """
        CREATE TABLE IF NOT EXISTS data_replicator_control.monitor (
            singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
            scheduler_at timestamptz NOT NULL DEFAULT now(), evaluated_at timestamptz);
        INSERT INTO data_replicator_control.monitor(singleton) VALUES(true) ON CONFLICT DO NOTHING;
        CREATE TABLE IF NOT EXISTS data_replicator_control.incidents (
            id uuid PRIMARY KEY, pipeline_id uuid NOT NULL, pipeline text NOT NULL, rule text NOT NULL,
            state jsonb NOT NULL, opened_at timestamptz, closed_at timestamptz,
            acknowledged_at timestamptz, snoozed_until timestamptz);
        CREATE UNIQUE INDEX IF NOT EXISTS one_live_condition
            ON data_replicator_control.incidents(pipeline_id,rule) WHERE closed_at IS NULL;
        CREATE INDEX IF NOT EXISTS recent_incidents ON data_replicator_control.incidents(closed_at DESC);
        CREATE TABLE IF NOT EXISTS data_replicator_control.deliveries (
            event_id uuid PRIMARY KEY, incident_id uuid NOT NULL REFERENCES data_replicator_control.incidents(id),
            configuration uuid NOT NULL, sequence integer NOT NULL, channel text NOT NULL, message jsonb NOT NULL,
            status text NOT NULL DEFAULT 'Queued', attempts int NOT NULL DEFAULT 0,
            due_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
            UNIQUE(incident_id,sequence,channel));
        CREATE INDEX IF NOT EXISTS pending_delivery ON data_replicator_control.deliveries(due_at)
            WHERE status IN ('Queued','Retry','Sending');
        """;

    private sealed record Tracked(Guid Id, AlertState State, bool Acknowledged, bool Snoozed);

    // Keep decisions on the same catalog revision as the policy and channel
    // credentials. A standby may still have the previous revision cached.
    internal static async Task<bool> CurrentAsync(NpgsqlConnection db, NpgsqlTransaction tx, long revision, CancellationToken token)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT true FROM data_replicator_control.catalog WHERE singleton AND revision=$1 FOR SHARE
            """, db, tx);
        cmd.Parameters.AddWithValue(revision);
        return await cmd.ExecuteScalarAsync(token) is true;
    }

    // Call inside the evaluator's transaction. Each transition and all of its
    // channel events become durable together. No network sends happen here.
    internal static async Task EvaluateAsync(NpgsqlConnection db, NpgsqlTransaction tx, ReplicationOptions settings,
        IEnumerable<AlertSample> samples, DateTime now, CancellationToken token)
    {
        var current = new Dictionary<(Guid, string), Tracked>();
        await using var load = new NpgsqlCommand("""
            SELECT id, pipeline_id, rule, state::text, acknowledged_at IS NOT NULL,
                   coalesce(snoozed_until > now(),false)
            FROM data_replicator_control.incidents WHERE closed_at IS NULL FOR UPDATE
            """, db, tx);
        await using (var rows = await load.ExecuteReaderAsync(token))
        {
            while (await rows.ReadAsync(token))
                current.Add((rows.GetGuid(1), rows.GetString(2)), new(rows.GetGuid(0),
                    JsonSerializer.Deserialize<AlertState>(rows.GetString(3))!, rows.GetBoolean(4), rows.GetBoolean(5)));
        }

        await using var batch = new NpgsqlBatch(db, tx);
        foreach (var sample in samples)
        {
            current.Remove((sample.PipelineId, sample.Rule), out var previous);
            if (previous is null && sample.Severity is null) continue;
            var id = previous?.Id ?? Guid.NewGuid();
            var (next, transition) = (previous?.State ?? new AlertState(now)).Observe(sample, settings.Alerts,
                now, previous?.Acknowledged == true, previous?.Snoozed == true);
            if (next == previous?.State) continue;
            if (next is null)
            {
                Append("DELETE FROM data_replicator_control.incidents WHERE id=$1 AND opened_at IS NULL", id);
                continue;
            }

            Append("""
                INSERT INTO data_replicator_control.incidents AS i
                    (id,pipeline_id,pipeline,rule,state,opened_at)
                VALUES($1,$2,$3,$4,$5::jsonb,CASE WHEN $6 THEN $8::timestamptz END)
                ON CONFLICT(id) DO UPDATE SET state=excluded.state,
                    opened_at=coalesce(i.opened_at,excluded.opened_at),
                    closed_at=CASE WHEN $7 THEN $8::timestamptz END
                """, id, sample.PipelineId, sample.Pipeline, sample.Rule, JsonSerializer.Serialize(next),
                transition == "Opened", transition == "Recovered", now);
            if (transition is null) continue;
            if (transition is "Recovered" or "Escalated")
                Append("""
                    UPDATE data_replicator_control.deliveries SET status='Superseded', updated_at=now()
                    WHERE incident_id=$1 AND status IN ('Queued','Retry')
                    """, id);

            if (settings.Notifications.EmailEnabled) Enqueue("Email");
            if (settings.Notifications.WebhookEnabled) Enqueue("Webhook");

            void Enqueue(string channel)
            {
                var message = new NotificationMessage(Guid.NewGuid(), id, sample.Pipeline, sample.Rule, next.Severity!,
                    transition, transition == "Recovered" ? "The condition cleared. Last observation: " + next.Detail : next.Detail, now);
                Append("""
                    INSERT INTO data_replicator_control.deliveries(event_id,incident_id,sequence,channel,message,configuration)
                    SELECT $1,$2,$3,$4,$5::jsonb,$7
                    WHERE NOT $6 OR EXISTS (SELECT FROM data_replicator_control.deliveries
                        WHERE incident_id=$2 AND channel=$4 AND configuration=$7 AND status IN ('Sent','Sending','Unconfirmed'))
                    ON CONFLICT DO NOTHING
                    """, message.EventId, id, next.Sequence, channel, JsonSerializer.Serialize(message), transition == "Recovered", settings.NotificationRevision);
            }
        }
        // A missing observation cannot count towards sustained failure or
        // confirmed recovery. Keep open incidents and their notification IDs.
        foreach (var missing in current.Values)
        {
            if (missing.State.Severity is null)
                Append("DELETE FROM data_replicator_control.incidents WHERE id=$1 AND opened_at IS NULL", missing.Id);
            else if (missing.State.HealthySince is not null || missing.State.CriticalSince is not null)
                Append("UPDATE data_replicator_control.incidents SET state=$2::jsonb WHERE id=$1", missing.Id,
                    JsonSerializer.Serialize(missing.State with { HealthySince = null, CriticalSince = null }));
        }
        if (batch.BatchCommands.Count != 0) await batch.ExecuteNonQueryAsync(token);

        void Append(string sql, params object[] args)
        {
            var command = new NpgsqlBatchCommand(sql);
            foreach (var arg in args) command.Parameters.AddWithValue(arg);
            batch.BatchCommands.Add(command);
        }
    }

    public async Task<IReadOnlyList<AlertIncident>> ReadAsync(CancellationToken token)
    {
        await using var db = await control.OpenControlConnectionAsync(token);
        await using var cmd = new NpgsqlCommand("""
            WITH visible AS (
                SELECT * FROM data_replicator_control.incidents WHERE opened_at IS NOT NULL AND closed_at IS NULL
                UNION ALL
                (SELECT * FROM data_replicator_control.incidents WHERE closed_at IS NOT NULL ORDER BY closed_at DESC LIMIT 100)
            )
            SELECT id,pipeline_id,pipeline,rule,state->>'Severity',state->>'Detail',
                   opened_at,closed_at,acknowledged_at,snoozed_until,
                   coalesce((SELECT string_agg(channel || ' ' || (message->>'Transition') || ' ' || status ||
                            CASE WHEN attempts>1 THEN ' (' || attempts || ' attempts)' ELSE '' END,
                            ' · ' ORDER BY sequence DESC,channel)
                        FROM (SELECT * FROM data_replicator_control.deliveries WHERE incident_id=i.id
                              ORDER BY sequence DESC,channel LIMIT 6) d),'No deliveries')
            FROM visible i ORDER BY closed_at DESC NULLS FIRST, opened_at DESC
            """, db);
        var results = new List<AlertIncident>();
        await using var rows = await cmd.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token))
        {
            DateTime? At(int i) => rows.IsDBNull(i) ? null : rows.GetDateTime(i);
            results.Add(new(rows.GetGuid(0), rows.GetGuid(1), rows.GetString(2), rows.GetString(3), rows.GetString(4),
                rows.GetString(5), rows.GetDateTime(6), At(7), At(8), At(9), rows.GetString(10)));
        }
        return results;
    }

    public Task AcknowledgeAsync(Guid id, CancellationToken token) => UpdateAsync(id, null, token);
    public Task SnoozeAsync(Guid id, int minutes, CancellationToken token) => minutes is >= 0 and <= 1440
        ? UpdateAsync(id, minutes, token) : throw new ReplicationException("Choose a snooze duration of up to 24 hours.");

    private async Task UpdateAsync(Guid id, int? minutes, CancellationToken token)
    {
        await using var db = await control.OpenControlConnectionAsync(token);
        await using var tx = await db.BeginTransactionAsync(token);
        await using var change = new NpgsqlCommand("""
            UPDATE data_replicator_control.incidents SET
                acknowledged_at=CASE WHEN $2=-1 THEN coalesce(acknowledged_at,now()) ELSE acknowledged_at END,
                snoozed_until=CASE WHEN $2=-1 THEN snoozed_until WHEN $2>0 THEN now()+$2*interval '1 minute' END
            WHERE id=$1 AND opened_at IS NOT NULL AND closed_at IS NULL
            """, db, tx);
        change.Parameters.AddWithValue(id);
        change.Parameters.AddWithValue(minutes ?? -1);
        if (await change.ExecuteNonQueryAsync(token) != 1) throw new ReplicationException("This incident is no longer active.");
        if (minutes is null)
        {
            await using var stop = new NpgsqlCommand("""
                UPDATE data_replicator_control.deliveries SET status='Superseded', updated_at=now()
                WHERE incident_id=$1 AND status IN ('Queued','Retry') AND message->>'Transition'='Reminder'
                """, db, tx);
            stop.Parameters.AddWithValue(id);
            await stop.ExecuteNonQueryAsync(token);
        }
        await using var audit = new NpgsqlCommand("""
            INSERT INTO data_replicator_control.audit(node_id,revision,operation)
            SELECT $1,revision,$2 FROM data_replicator_control.catalog WHERE singleton
            """, db, tx);
        audit.Parameters.AddWithValue(control.NodeId);
        audit.Parameters.AddWithValue(minutes is null ? $"Acknowledge {id}" : $"Snooze {id} for {minutes} minutes");
        await audit.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
    }
}
