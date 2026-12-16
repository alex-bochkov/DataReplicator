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

Upgrade all workers together. Stop old workers before starting this version. The distributor role needs to apply the additive v3 migration, which adds a chunk table and preserves existing inline payloads. Older workers cannot read chunked commits. The service leaves any legacy SQL Server objects untouched. Existing signatures are recognized using stored capture metadata when available. If a legacy binding cannot be verified, review the capture and plan a fresh snapshot. Check the CDC wait timeout in existing catalogs.

See [Work with change data](https://learn.microsoft.com/sql/relational-databases/track-changes/work-with-change-data-sql-server) for SQL Server capture latency and time mapping.

## Steady state

The publisher acquires a transaction-scoped advisory lock, reads the stream's persisted source projection and checks the live database GUID, recovery fork, capture tables, DDL, CDC head and low watermarks in the source read. It can cold-start with every target offline. It reads bounded windows and reduces them at commit boundaries. A single transaction larger than the in-memory window uses disk staging.

Each mapped commit becomes one versioned binary payload. The ordered change list includes update key images. SHA-256 covers the stream ID, preceding position and payload including commit LSN. SQL Server LSNs are sparse. A zero-change watermark closes a window whose last position has no mapped changes. The transaction rows, retained-byte count and capture checkpoint commit together with synchronous commit enabled. A unique key rejects duplicate positions. After an uncertain commit the publisher reloads its durable position.

Subscribers bind the persisted source schema to the live target and can drain captured data while SQL Server is unavailable. Each acquires its own session lock. The subscriber checks the predecessor, checksum and shape, then applies a complete commit and advances the destination checkpoint in one transaction. It checks the prior position and binding under a row lock. A checkpoint at a snapshot or validation marker can fall between records. A predecessor greater than the checkpoint indicates a gap and blocks replay.

The distributor acknowledgement follows committed work. A restart repairs a lagging acknowledgement from the destination. An acknowledgement ahead of the destination, a destination behind the retained floor, or an unexplained destination ahead of capture blocks delivery. Restore histories require operator review.

## Large transactions

When a single source commit exceeds the row or memory window, the service reads just that commit again under the same SQL Server snapshot. Each table contributes an ordered run. A merge by command ID and sequence pairs update images and rejects ambiguous ordering. The merge keeps one offset per table. Direct delivery, snapshot overlap and subscriber replay can consume the resulting ordered changes in bounded batches while preserving one target transaction and one checkpoint.

- A staged commit can contain up to **1 GiB of encoded data and 10 million mapped changes**. Each individual CDC image still needs to fit the configured memory window. A single update may hold both images. Memory estimates exclude provider buffers, object overhead and runtime allocations.
- Reserve at least **2.2 GiB of free local temp space per simultaneous staged capture** for the sorted runs and merged payload. Reserve **1 GiB per simultaneous subscriber replay** plus operational headroom. Monitor temp volume, SQL Server version storage and PostgreSQL disk and WAL under representative load.
- Protect the service account's temp directory as business data. Use a private, writable local directory on an encrypted volume. Files are private and delete on close. They are disposable even after a service crash. The durable resume point is always the last committed checkpoint.
- A staged payload uses a v2 manifest and ordered 1 MiB chunks in `data_replicator_distributor.transaction_chunks`. The SHA-256 digest covers the same stream, predecessor and complete ordered bytes as inline replay. Chunks, manifest, retained bytes and stream checkpoint commit together. Pruning the parent record also removes its chunks after all subscriber and age checks.
- Check free space and directory permissions on staging errors. For a single image above the memory limit, increase **Settings > CDC window** within the available memory budget. For a commit beyond the fixed staging limits, preserve CDC retention and assess recovery before resuming. Never advance a checkpoint past a failed commit.

## Retention and capacity

The publisher removes at most 2,048 eligible records per cleanup transaction, in commit order. Cleanup requires both the configured minimum age and acknowledgement by every enabled subscriber. A null acknowledgement blocks deletion. Pausing delivery keeps the subscriber enabled. The payload budget limits encoded bytes per stream, excluding PostgreSQL indexes, row overhead, WAL and backups. Monitor physical storage separately.

If cleanup on SQL Server overtakes capture, repair the capture job and verify source identity. A fresh snapshot can re-establish current state. The publisher may cross the gap only when every enabled consumer has acknowledged a replacement snapshot beyond the old capture position on the same lineage. It restarts at the earliest of those snapshot positions. Historical transactions already removed by SQL Server cannot be recovered from a new snapshot.

## Ownership

The scheduler holds a PostgreSQL session advisory lock on a dedicated unpooled control connection. Standbys poll and take over after the session releases its lock. The active scheduler stops its tasks if catalog refresh, membership or the leadership check fails. Distributor writes and target writes also have independent local locks and checkpoint checks. Configure single-writer database endpoints with session affinity. A database failover that allows two writable primaries is outside this protocol.

Status and commands are stored in the shared catalog. Pause and resume can be retried on takeover. Dispatched snapshots and validations with unknown results are flagged for review and require fresh confirmation. A control database outage stops scheduled work, including capture. Database high availability remains a separate deployment responsibility.

## Repeat the large commit test

The PostgreSQL integration suite generates one 4,097-change transaction by default. To exercise 1,000,001 changes, set `DR_TEST_LARGE_COMMIT=1` and `DR_TEST_POSTGRES` to administrative credentials for a disposable PostgreSQL test server. Then run the following command from the repository root.

```text
dotnet test DataReplicator.slnx -c Release --filter FullyQualifiedName~StagedLoadIntegrationTests --logger "console;verbosity=detailed"
```

The test creates two temporary databases, rejects a quota one byte too small, publishes at the exact limit, verifies every decoded row, applies to the second database, checks all keys and labels and verifies pruning. It reports elapsed time and test host peak memory. The input is synthetic CDC. For a real SQL Server CDC transaction, also set `DR_TEST_SQLSERVER` for a disposable SQL Server instance and run the `StagedCrossTableCommitSurvivesRollbackCorruptionAndRestart` integration test.
