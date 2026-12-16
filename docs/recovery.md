# Operations and production qualification

## Monitor a pilot

Check the active and standby nodes in **Cluster**. Poll the following endpoints over a restricted management network. They expose HTTP status only.

| Path | Expected result | Response to failure |
| --- | --- | --- |
| `/health/live` | 200 while Kestrel is responding | Check service startup, Windows recovery events and service profile. |
| `/health/ready` | 200 after configuration with a recent control refresh | Check local setup, protected node state, control database connectivity and catalog identity. |
| `/health/replication` | 200 with a ready node and no current pipeline alerts | Inspect pipeline status, errors, validation results, retention and capacity. A prolonged pause can open an incident. Review worker progress and open alerts. |

Open **Alerts** for active incidents, delivery results and recovery history. Administrators configure **Alert policies** and **Notifications** in the browser. The service can report a stopped peer while a surviving node has control database access. Keep independent external checks for a complete outage. Monitor disk capacity, WAL, SQL Server Agent and database availability separately.

Open a pipeline for the reader and apply heartbeats, checkpoints and CDC scan health. An idle database can have an older capture head. Check scan progress and pending work before treating head age as a stall. See the [monitoring guide](monitoring.md) for threshold defaults, notification delivery and unknown outcomes.

## Checkpoint recovery wizard

Open the affected **Pipeline** and choose **Recovery wizard** as an administrator. Keep the original backups intact. Fence previous primaries, suspend unrelated changes and restore each destination's mapped tables, `pipeline_state` and `table_ownership` from a single consistent backup. The target binding includes PostgreSQL table OIDs. Physical restores preserve those identifiers. A logical import that recreates tables may require a separately reviewed fresh initialization. Restore the catalog and distributor to the same site and stream. Reconnect nodes to the existing catalog if necessary. Use a separate environment for recovery rehearsals.

1. **Verify the restore point.** Refresh the read-only checks. Compare the database GUID, recovery fork, CDC low watermarks, capture position, retained floor and authoritative target checkpoint. Review each subscriber independently. Its registered snapshot can precede target publication. An acknowledgement is a retention hint. Neither proves the current destination contents.
2. **Follow the proposed action.** Confirm each step separately. A review expires after ten minutes. Refresh after a worker finishes or if an operation times out. Recheck the current positions before repeating any interrupted operation.
3. **Verify catch-up.** Check alerts, capture, apply progress and backlog. Run a fresh full comparison. Check the UTC completion time and every table's missing and extra counts. Compare against an independent source ledger for historical completeness. Record the recovery interval and any lost history.

| Finding | Action |
| --- | --- |
| Retained history covers the target | Resume the paused subscriber. A lagging acknowledgement is repaired by the normal worker using its committed target checkpoint. |
| A restored target is behind its acknowledgement | Pause first. If the replay chain is intact, review the checkpoint and confirm the exact pipeline name. **Repair acknowledgement** moves only that consumer's retention hint back to the verified target checkpoint. It never edits a target LSN, changes target rows or writes to SQL Server. Check the new positions, then explicitly resume. |
| Required records precede the retained floor or SQL Server has lost CDC coverage | Prefer restoring a compatible backup. If the binding still matches, the wizard can request a replacement snapshot after a pause and explicit confirmation. It replaces all mapped target rows and resumes delivery. Every subscriber needs a compatible replacement after a shared CDC gap. Lost transaction history remains lost. |
| Missing metadata, unverified lineage, damaged queue, inconsistent ownership, unrecognized position or source head regression | Recovery is blocked. Restore the correct databases and resolve the mismatch before retrying. Use a new stream for a changed source. Never fabricate a checkpoint. |

Recovery checks use live endpoints. The distributor check follows ordered predecessor and sequence metadata through capture and decodes the first pending transaction. Ordinary replay verifies every subsequent payload before applying it. Checks have a 60-second deadline. A successful review cannot establish that a backup contains the correct application rows. Explicitly verify the backup before approving replay.

Acknowledgement repair requires a healthy managed site. The control audit records the request before either database is changed. The service takes the destination lock and the publisher's stream lock, rechecks the approved state, commits the conservative retention pin, then clears only the matching destination history warning. If interrupted between commits, refresh and confirm the remaining cleanup while still paused. Audit entries record intent. The destination and distributor show the outcome.

## Recovery procedures

| Event | Operator action | Verification |
| --- | --- | --- |
| Application host fails | Check the surviving node and the control database. Allow the failed session to expire. Investigate any outstanding snapshot or validation before resubmitting it. | One active scheduler, advancing capture and delivery, consistent rows. |
| Target offline | Restore the target connection. Monitor pending records and retained bytes during the outage. | Capture continued independently, the target drains from its own durable checkpoint and other consumers remain current. |
| Distributor or control outage | Restore the same database lineage. Check SQL Server CDC retention immediately. Use the local reconnect form on each node after control account rotation. | Publisher reloads a durable checkpoint, applies only complete windows and stays within CDC history. |
| Capacity exceeded | Recover slow subscribers, add space and review the payload budget or retention duration. Avoid deleting transactions or disabling a consumer to free space. | Cleanup advances after all subscribers acknowledge. Capture resumes without skipping the blocked window. |
| Constraint failure or unexpected row count | Locate the failed commit and reconcile unauthorized target writes or schema drift under a maintenance procedure. | The whole failed source transaction rolls back. Retry succeeds and row validation matches. |
| Missing or damaged distributor record | Stop affected delivery. Recover a consistent distributor backup and retained source history, or plan a controlled reinitialization. | Check predecessor continuity, checksums and all consumer positions. Never edit LSNs to bypass a gap. |
| Source DDL or capture drift | Open **Review source schema** on a distributed pipeline. Follow [schema recovery](schema-evolution.md) and watch the CDC retention window. | The new or recovered stream passes row validation for each destination. |
| CDC gap | Investigate capture and retention. For the same source lineage, review the impact of a fresh snapshot on every subscriber and confirm each replacement separately. | All subscribers acknowledge new snapshots. Verify current rows and report any unrecoverable history. Changed lineage requires a new stream and separate migration. |
| Node key ring unavailable | Restore the correct profile and keys or join from a clean installation using the existing administrator password. | Node reads the original catalog. No second catalog is created. |

## Release evidence still required

1. Record workload-specific throughput, longest expected target and source outages, allowed replication lag, RPO and RTO. Size CDC retention for detection, repair and catch-up. Measure source bytes per second and encoded stream growth during peak traffic.
2. Test the exact Windows Server image, service account, managed TLS endpoints, database roles and package rollback. Protect release tags and configure release reviewers. Review the two shared dashboard roles against enterprise identity and audit requirements.
3. In an isolated environment, replay a representative multi-table workload with an independent source transaction ledger. Record row counts, keyed comparisons, transaction ordering, backlog, catch-up time, memory, disk and source impact over a sustained run. Include oversized transactions and slow consumers.
4. Exercise SQL Server availability group failover, PostgreSQL primary replacement, network isolation, disk exhaustion and prolonged downtime. Confirm database-level fencing and committed WAL durability. Repeat with failed service hosts during initialization, capture and target commits.
5. Restore the catalog, distributor and destinations from backups in isolation. Compare the captured position, retained floor, each acknowledgement and each authoritative destination checkpoint. Reconcile against the independent ledger. Record measured recovery times and lost history, if any, before deciding whether to release.

CI covers disposable database tests and service checks. It cannot establish a production RPO or RTO for a specific infrastructure deployment.
