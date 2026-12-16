# Monitoring and notifications

## Configure a site

1. Upgrade all nodes together. Back up the control database and node profiles first. The service creates monitoring tables in the existing PostgreSQL control schema. An older node that edits the encrypted catalog can discard settings it does not understand.
2. Check **Cluster** for enabled nodes, then open an initialized pipeline. Check that its reader and target heartbeats advance. A direct pipeline has one worker. Review [native CDC monitoring](cdc-health.md) if the SQL Server probe shows missing telemetry.
3. Under **Alerts > Alert policies**, review the site thresholds. Administrators can change them without restarting. Count the longest planned polling interval, maintenance window and normal catch-up time when setting limits.
4. Under **Notifications**, save an SMTP relay with STARTTLS, an HTTPS webhook, or both. Both channels start disabled. Use **Send test** for each enabled channel after saving. This sends a real test message from the current node. Verify connectivity and certificates on each possible leader.
5. From outside the service, poll the [health endpoints](recovery.md). A running node can report another node's outage. If every node stops, or the control database is offline, the site cannot persist and send its own alert.

The shared catalog protects channel settings with the same encryption as database endpoints. Saving a replacement configuration cancels older queued messages when they come up for delivery. A send already in progress may finish. A blank secret retains its saved value only for the same destination. Disable and save to clear that channel's secrets. Confirm the configuration on the standby before scheduling a takeover. Legacy file-based installations have live diagnostics only.

## Default policy

| Signal | Warning | Critical |
| --- | ---: | ---: |
| Enabled service node missing | 30 s | 60 s |
| Scheduler heartbeat overdue | 15 s | 60 s |
| Reader, direct or apply worker overdue | 60 s | 3 min |
| No checkpoint progress with work pending | 2 min | 5 min |
| Snapshot or validation heartbeat overdue | 5 min | 15 min |
| Worker or connection failure | 1 min | 5 min |
| Consecutive failed attempts | 3 | 10 |
| Paused delivery | 5 min | 15 min |
| SQL Server CDC scan inactivity | 1 min | 3 min |
| Native capture latency or distributor lag | 30 s | 2 min |
| Target apply lag | 1 min | 5 min |
| End-to-end lag | 2 min | 10 min |
| Continuous distributor backlog | 5 min | 15 min |
| Retained payload as a share of the stream limit | 80% | 95% |
| Estimated time to distributor capacity | 4 h or less | 1 h or less |
| CDC retention margin while at least a minute behind | 2 h or less | 30 min or less |

- The active node evaluates conditions about every five seconds. Time-based availability and retry rules already have a persistence period. Other performance thresholds and probe errors must persist for 15 seconds by default. Integrity failures, CDC disabled and validation mismatches open critical incidents on detection.
- Source monitoring uses a read-only sweep every 15 seconds. Each source alias and shared capture stream has a representative pipeline. A failed distributor connection opens one incident per alias. Subscriber checkpoints and target failures are independent.
- Idle polls and scheduled backoff count as expected waits. An old capture head on a quiet database does not by itself imply a stall. Snapshot and validation operations have separate limits. Normal target lag and backlog rules apply during streaming. A paused subscriber still pins retained data.
- Target lag measures source commit times at the target input and at the applied checkpoint. Direct delivery uses SQL Server as the input. Distributed delivery uses the distributed checkpoint. The end-to-end estimate adds distributor lag and native capture latency when measured. A stage alert suppresses an equal or lower combined alert. The estimate is limited by the available samples and is not a transaction-level latency trace.
- Each stream has one [capacity incident](distributor-capacity.md) at the higher of its percentage and time-to-capacity severity. A minimum retention projection above budget also raises a warning. Waiting for space raises an immediate critical incident, even if one large transaction blocked capture below the normal usage threshold.
- The retention margin compares the captured or applied checkpoint time with the newest low watermark among the mapped tables. It measures history already stored. Keep monitoring SQL Server cleanup and disk usage separately.

## Respond to an incident

**Alerts** shows current incidents, up to 100 recent recoveries, and the six most recent channel events per incident. Select a pipeline to inspect individual stage measurements, checkpoints and errors. Review cluster and distributor incidents by node or connection alias. The replication endpoint can turn unhealthy at the first live breach, before a notification is due.

- **Acknowledge** stops reminders for this incident. A warning can still escalate and a recovery can still be delivered.
- **Snooze** delays unsent notifications for up to 24 hours. **Resume notifications** ends the delay. Monitoring and health checks continue during a snooze.
- An incident keeps its highest severity until 30 seconds of confirmed recovery by default. Lost visibility does not confirm recovery. A later recurrence gets a new incident ID. Unacknowledged incidents have a default 60-minute reminder interval. Set it to zero to disable reminders.

## Delivery and failure handling

PostgreSQL stores the incident and its delivery events in one transaction. Each channel receives a stable event ID. Workers claim events before sending and do not hold a database transaction while contacting a receiver. The standby can report a missing scheduler. It cannot resolve pipeline incidents from stale runtime status.

The webhook receives a JSON POST with `eventId`, `incidentId`, `pipeline`, `rule`, `severity`, `transition`, `detail` and `occurredAtUtc`. Deduplicate by `Idempotency-Key`. Return HTTP 2xx within 15 seconds. The sender does not follow redirects. Email uses a stable Message-ID.

A failed attempt retries after 30, 60, 120, 240 and 480 seconds, then shows **Failed**. Newer escalation or recovery events can supersede unsent notices. If a sender crashes before recording its result, the queue marks the attempt **Unconfirmed** after one minute. Verify receipt with the receiver. Automatic replay of an uncertain claim could duplicate a page, and the receiver might never have accepted it. Transport failures after acceptance can still produce duplicates on retry, especially for email. A receiver is responsible for final delivery after accepting a message.

Incident history and delivery metadata persist in the control database. Restrict access, include the schema in backups and plan storage for retained events. The dashboard display limit does not delete older records.
