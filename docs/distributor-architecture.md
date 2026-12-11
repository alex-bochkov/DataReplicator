# PostgreSQL distribution

A **pipeline** owns one destination. A **stream** owns the ordered capture of the selected source columns. The first pipeline defaults to using its own ID for the stream. Subsequent pipelines can share the capture stream and rename destination objects independently. Source alias, distributor alias, ordered capture instances and ordered source columns must match. Snapshot and validation barriers are per destination.

## Storage and isolation

- The shared catalog lives in `data_replicator_control`. Its encrypted payload holds endpoint settings, limits and definitions. Node membership, non-secret status, action requests and event history are separate tables. The service profile contains a protected connection and key for this node. On Windows, the key ring is protected with DPAPI.
- The distributor uses its own PostgreSQL connection pool and [embedded schema migration](../sql/postgres-distributor.sql). The control database and distributor can share a database. Keep target databases separate. A shared host creates a shared failure domain.
- Each target maintains `data_replicator.pipeline_state` and `table_ownership`. A target exclusively owns the checkpoint that governs its replay. Preserve both metadata and application tables in the same backup.
- Captured rows are business data. Protect the distributor, PostgreSQL WAL, logs and backups accordingly. Payload checksums detect accidental damage. They do not protect against privileged database modifications.

## Snapshot and publication

1. Briefly fence the selected SQL Server tables, write a CDC marker and anchor a single snapshot. Release the source locks before copying.
2. Load temporary PostgreSQL staging, apply intervening CDC through a fixed head, verify counts and recheck the binding. Stage and publish under one target transaction.
3. Before the target transaction commits, register the stream and consumer in a separate durable distributor transaction. The first snapshot establishes the initial capture position. Joining consumers never push an existing publisher forward. A registration without a committed destination can pin cleanup until initialization is retried.
4. Commit the destination data and checkpoint together. Acknowledge the position separately. A crash after commit is recovered by reading the target again.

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
