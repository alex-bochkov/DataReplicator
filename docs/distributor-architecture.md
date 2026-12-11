# PostgreSQL distribution

A **pipeline** owns one destination. A **stream** owns the ordered capture of the selected source columns. The first pipeline defaults to using its own ID for the stream. Subsequent pipelines can share the capture stream and rename destination objects independently. Source alias, distributor alias, ordered capture instances and ordered source columns must match. Snapshot and validation barriers are per destination.

## Storage and isolation

- The shared catalog lives in `data_replicator_control`. Its encrypted payload holds endpoint settings, limits and definitions. Node membership, non-secret status, action requests and event history are separate tables. The service profile contains a protected connection and key for this node. On Windows, the key ring is protected with DPAPI.
- The distributor uses its own PostgreSQL connection pool and [embedded schema migration](../sql/postgres-distributor.sql). The control database and distributor can share a database. Keep target databases separate. A shared host creates a shared failure domain.
- Each target maintains `data_replicator.pipeline_state` and `table_ownership`. A target exclusively owns the checkpoint that governs its replay. Preserve both metadata and application tables in the same backup.
- Captured rows are business data. Protect the distributor, PostgreSQL WAL, logs and backups accordingly. Payload checksums detect accidental damage. They do not protect against privileged database modifications.

## Snapshot and publication

1. Read the lower CDC LSN on the source primary, then anchor a single SQL Server SNAPSHOT transaction by reading a mapped table. Sample the source clock immediately after the first read. The lower LSN can lag behind transactions already visible in the snapshot.
2. Copy into keyed PostgreSQL temporary tables. On a second source connection wait for the mapped CDC head to exceed the lower position and its source time to exceed the anchor by more than 4 ms. This allows for SQL Server datetime rounding. Use the LSN to bound replay. The source clock must be stable. A stalled capture process, detected clock regression or offset change, missing overlap or schema mismatch fails the operation. On a quiet database, the wait can depend on CDC idle scan entries.
3. Reconcile all mapped changes in (lower, upper] in order. Staging tolerates an already applied insert or delete and replaces update images by key, removing the previous key when it changes. The temporary tables now represent state at the upper LSN. Verify row counts and recheck the binding. Normal subscriber replay retains strict affected-row checks.
4. Before committing the target, register the stream and consumer and record the range in `data_replicator_distributor.markers` in one distributor transaction. The first snapshot establishes the initial capture position. Joining consumers never push an existing publisher forward. A registration without a committed destination can pin cleanup until initialization is retried.
5. Commit destination data and checkpoint together. Acknowledge separately. For validation, first align the target to a new upper LSN, record the validation boundary, reconcile the comparison copy to the same LSN and compare all mapped rows. A marker alone proves neither publication nor successful validation. Inspect the target checkpoint and validation results.

Upgrade all workers together. Stop old workers before starting this version. The distributor role needs to apply the additive v2 migration. The service leaves any legacy SQL Server objects untouched. Existing signatures are recognized using stored capture metadata when available. If a legacy binding cannot be verified, review the capture and plan a fresh snapshot. Check the CDC wait timeout in existing catalogs.

See [Work with change data](https://learn.microsoft.com/sql/relational-databases/track-changes/work-with-change-data-sql-server) for SQL Server capture latency and time mapping.

## Steady state

The publisher acquires a transaction-scoped advisory lock, reads the stream's persisted source projection and checks the live database GUID, recovery fork, capture tables, DDL, CDC head and low watermarks in the source read. It can cold-start with every target offline. It reads bounded windows and reduces them at commit boundaries. A transaction that exceeds the configured limits blocks capture and raises an error.

Each mapped commit becomes one versioned binary payload. The ordered change list includes update key images. SHA-256 covers the stream ID, preceding position and payload including commit LSN. SQL Server LSNs are sparse. A zero-change watermark closes a window whose last position has no mapped changes. The transaction rows, retained-byte count and capture checkpoint commit together with synchronous commit enabled. A unique key rejects duplicate positions. After an uncertain commit the publisher reloads its durable position.

Subscribers bind the persisted source schema to the live target and can drain captured data while SQL Server is unavailable. Each acquires its own session lock. The subscriber checks the predecessor, checksum and shape, then applies a complete commit and advances the destination checkpoint in one transaction. It checks the prior position and binding under a row lock. A checkpoint at a snapshot or validation marker can fall between records. A predecessor greater than the checkpoint indicates a gap and blocks replay.

The distributor acknowledgement follows committed work. A restart repairs a lagging acknowledgement from the destination. An acknowledgement ahead of the destination, a destination behind the retained floor, or an unexplained destination ahead of capture blocks delivery. Restore histories require operator review.

## Retention and capacity

The publisher removes at most 2,048 eligible records per cleanup transaction, in commit order. Cleanup requires both the configured minimum age and acknowledgement by every enabled subscriber. A null acknowledgement blocks deletion. Pausing delivery keeps the subscriber enabled. The payload budget limits encoded bytes per stream, excluding PostgreSQL indexes, row overhead, WAL and backups. Monitor physical storage separately.

If cleanup on SQL Server overtakes capture, repair the capture job and verify source identity. A fresh snapshot can re-establish current state. The publisher may cross the gap only when every enabled consumer has acknowledged a replacement snapshot beyond the old capture position on the same lineage. It restarts at the earliest of those snapshot positions. Historical transactions already removed by SQL Server cannot be recovered from a new snapshot.

## Ownership

The scheduler holds a PostgreSQL session advisory lock on a dedicated unpooled control connection. Standbys poll and take over after the session releases its lock. The active scheduler stops its tasks if catalog refresh, membership or the leadership check fails. Distributor writes and target writes also have independent local locks and checkpoint checks. Configure single-writer database endpoints with session affinity. A database failover that allows two writable primaries is outside this protocol.

Status and commands are stored in the shared catalog. Pause and resume can be retried on takeover. Dispatched snapshots and validations with unknown results are flagged for review and require fresh confirmation. A control database outage stops scheduled work, including capture. Database high availability remains a separate deployment responsibility.
