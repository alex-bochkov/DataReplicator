# DataReplicator pilot checklist

Use a dedicated source with CDC already running, disposable destination tables and a separate PostgreSQL distributor connection. **Start snapshot replaces every row in the mapped destination tables.** Use a separate fixture writer to generate test data. Keep the service login read-only on SQL Server.

## Before startup

1. Use the DataReplicator-win-x64 artifact from the exact main commit you want to test. Check version.txt and the SHA-256 checksum. See [Windows deployment](windows-deployment.md) for service installation and upgrades.
2. For an upgrade, preserve the catalog, distributor, destination rows and metadata, and node profile. Stop all old workers. For builds with disk staging, the distributor role needs permission to apply schema v3, which adds transaction chunks. Keep workers on the same version. Existing AG sources bound to a physical database GUID require a new stream and fresh destination snapshot. Review [database failover](failover-qualification.md) first.
3. Confirm free disk space for PostgreSQL data, indexes, WAL and backups. Secure the service account's temporary directory. Allow at least 2.2 GiB per concurrent staging reader and 1 GiB per concurrent large-commit subscriber, plus operational headroom. On the source, check CDC retention, snapshot isolation, reader visibility and character code pages.

## First test session

| Step | Exercise | Pass condition |
| --- | --- | --- |
| 1 | Open http://127.0.0.1:5155/ and configure the control catalog, source, distributor and target. Map a small parent and child table with compatible keys. | Both tables appear in the mapping review. The source login has no write access. |
| 2 | Start the snapshot. Insert, update, change a key and delete through the test writer. Roll back another transaction. | Both tables agree. The rolled-back values are absent. **Validate rows** reports no differences. |
| 3 | Pause the subscriber and issue another source transaction. Check the pipeline's **Stream capacity** panel. Resume delivery. | Capture continues. Backlog drains after resume. The first estimates appear after at least 30 seconds of samples. |
| 4 | In **Settings**, enable incremental reconciliation for a small pilot at one minute and 500 keys per side. Keep the fixture active. | **Reconciliation** shows completed pages and the expected checkpoint. A clean page only covers the keys shown for that check. |
| 5 | On schema v3, submit one test transaction larger than the configured row window. Watch service temp space and the two target tables. | The target publishes the complete transaction with its checkpoint. A restart does not duplicate the commit. |
| 6 | As an administrator, open **Recovery wizard** on the pipeline. Review the floor, capture position, target checkpoint and acknowledgement. | The normal path offers validation. A healthy target does not require acknowledgement repair. |
| 7 | Stop and restart the service, then submit a fresh source transaction. Check **Cluster**, **Alerts** and **Validate rows**. | The elected worker resumes delivery from durable state. All comparisons pass and outstanding incidents have an explanation. |

When testing AG promotion, confirm that the former primary has rejoined in the expected role and the active CDC capture job is scanning new transactions. An online SQL listener alone does not prove capture has resumed.

Stop on an unexplained gap, duplicate, partial commit, changed identity or failed comparison. Save the build version, UTC interval, pipeline ID, LSNs and sanitized error. Keep the original backups. Do not skip a transaction or manually advance a checkpoint.

## Extended qualification

Run the [fault and performance workload](qualification.md), [independent restore rehearsal](restore-rehearsal.md) and [database role-change drills](failover-qualification.md) on disposable infrastructure. Measure normal p95, catch-up throughput, longest restart, failover time and zero unexplained discrepancies. A short smoke run cannot establish sustained production capacity. Repeat at representative volume, network latency and durability settings before making a production decision.

Additional references include [capacity](distributor-capacity.md), [incremental comparisons](incremental-reconciliation.md), [capture and replay performance](replication-performance.md), [large transactions](distributor-architecture.md) and [recovery](recovery.md).
