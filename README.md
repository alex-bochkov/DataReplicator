# DataReplicator

DataReplicator is a .NET 10 Windows Service with a built-in Kestrel dashboard. It replicates SQL Server CDC changes to PostgreSQL and preserves source commit boundaries across the selected tables. It runs without IIS or a separately installed .NET runtime.

**Pilot status.** Start with the [pilot checklist](docs/pilot.md). Review the [deployment guide](docs/windows-deployment.md), [distribution protocol](docs/distributor-architecture.md) and [recovery and qualification guide](docs/recovery.md) before using production data.

| Delivery | How it works | Outage budget |
| --- | --- | --- |
| PostgreSQL distributor | One publisher captures a source projection. Each subscriber applies it to a separate destination and owns a checkpoint. | Capture can continue during a target outage until the configured payload budget or actual storage is exhausted. |
| Direct | One worker reads CDC and writes to a single target. | SQL Server must retain all changes until that target catches up. |

## Set up a pilot

1. Connect to the SQL Server primary using a **read-only account**. CDC, its capture process, `ALLOW_SNAPSHOT_ISOLATION` and capture instances with `__$command_id` must already be available. The service makes no source changes. It cannot initialize a source that lacks these prerequisites.
2. Check that the account can read all mapped rows unfiltered and unmasked, the mapped CDC change tables, capture metadata, DDL history, the LSN time mapping and CDC functions. Verify access to any required CDC gating roles and visibility of the database GUID and recovery fork in `sys.database_recovery_status`. The service needs neither a marker table nor write or DDL rights on SQL Server.
3. Choose an existing destination schema, such as `public`. Use a dedicated PostgreSQL role with `USAGE` on that schema and `CREATE` there for any missing tables. Prebuilt tables need compatible primary keys and CRUD permissions. The role also needs permission to create temporary tables and the `data_replicator` schema with metadata tables. Destination application access should be read-only.
4. Prepare a PostgreSQL control database for the shared catalog and a distributor database for captured data. They may be the same database. Use a separate database for each target role. Grant the setup roles permission to create and maintain their respective schemas. Smaller installations can put these databases on one server.
5. Install the [Windows package](docs/windows-deployment.md) and open [the local dashboard](http://127.0.0.1:5155/). Select **Create a new catalog**, enter the control database and set an administrator password. Optionally set a separate operator password. Existing nodes retain their settings on restart. Install a standby by selecting **Join an existing catalog** on another server.
6. In **Connections**, save independent SQL Server source, PostgreSQL distributor and destination aliases. Test each connection. Select **Add pipeline**, choose a new stream, an existing subscription stream or direct delivery, and review the table and column mappings. Reuse a stream only for the same ordered source projection.
7. Check **Settings** for polling, timeouts, window limits, minimum retention and maximum retained payload per stream. Review each destination before confirming **Start snapshot**. Publication replaces all rows in the mapped target tables. Configure additional destinations separately and initialize each.
8. Verify the source head, distributed and applied checkpoints. Run **Validate rows** on a representative workload. Use **Cluster** to confirm the active worker, heartbeat and standby participation. Configure external checks for the [health endpoints](docs/recovery.md).
9. Open **Alerts** to review incidents, set policies and confirm recovery. Configure and test email and HTTPS delivery under **Notifications**. See the [monitoring guide](docs/monitoring.md) for the default thresholds, [SQL Server diagnostic permissions](docs/cdc-health.md), failover behavior and retry limits.
10. Review [stream capacity](docs/distributor-capacity.md), then enable [incremental reconciliation](docs/incremental-reconciliation.md) in Settings when ready. Use **Recovery wizard** on the pipeline to review restored checkpoints and replay options.

Fresh installations require no command-line database parameters or JSON editing. Installations with existing host settings or a local pipeline file continue in legacy mode. Preserve their original catalog, target metadata and pipeline IDs. There is no automatic migration or live editing of existing mappings.

## Snapshot and ongoing replication

- **Save pipeline** checks the mappings and tests creation of missing PostgreSQL tables in a transaction that rolls back. **Start snapshot** creates missing tables for direct delivery and each subscriber. New tables, snapshot rows and the destination checkpoint commit together. Existing table definitions stay intact.
- New tables use the mapped names, types, nullability and source primary key order. Only mapped columns are included. Identity values are copied as ordinary values. Manage additional indexes, foreign keys, defaults and reader grants separately. If a table disappears during replication, verify the mapping and start a fresh snapshot to restore all rows.
- Initialization reads a lower CDC position, anchors a SQL Server SNAPSHOT transaction, then waits for CDC to progress beyond the snapshot using the source clock. It takes no explicit write-blocking table locks. Monitor SQL Server version storage and size the CDC wait timeout for quiet sources.
- The service reconciles the entire overlapping CDC range against a private, keyed copy in PostgreSQL. A missing range, schema drift or timeout stops publication. The distributor records snapshot and validation boundaries in `data_replicator_distributor.markers`. The destination data and authoritative checkpoint commit together. Direct delivery uses the same read-only algorithm without a distributor.
- The service reads bounded CDC windows and uses command IDs to order changes within each source commit. It keeps before and after images together when applying an update, including when the primary key changes. A missing or ambiguous image, failed write or staging failure preserves the checkpoint. The dashboard displays the failed LSN.
- **Pause** stops after the current source commit. **Resume** starts from the stored checkpoint. The capture job continues on SQL Server during a pause. In distributed mode the publisher also continues, and the paused target pins unacknowledged changes. If CDC retention overtakes capture, check the recovery procedure. A change to source lineage may require a new stream and separate target migration.
- **Validate rows** compares both sides at a new marker. It counts missing and extra rows across mapped columns, including mismatches with equal row counts. This reads all mapped data and can be expensive for large tables.
- The dashboard shows capture head age and apply lag from the same SQL Server clock. An idle source can have an older capture head. The per-table pending count covers the current bounded window.

Use **Settings** to tune transaction, row and memory limits for large source transactions. A window shrinks only at a commit boundary. If one commit exceeds the in-memory window, the service [stages it on disk](docs/distributor-architecture.md#large-transactions) and preserves atomic replay. Each row image still needs to fit the configured memory window. Keep enough CDC retention for the longest expected initialization, validation, and service outage.

## Supported mappings

- Tables need captured, non-null primary keys. Composite keys are supported. A pipeline maps one capture instance per source table.
- Destinations are ordinary PostgreSQL tables with compatible primary keys and column types. Destination foreign keys that reference selected tables must stay within the same pipeline and use `NO ACTION`. Make cycles deferrable. Avoid enabled user triggers, rewrite rules, and row security on the destination.
- Arrow notation below describes source to destination types. `bit → boolean`, `tinyint/smallint → smallint`, `int → integer`, `bigint → bigint`, `real/float → real/double precision`, `decimal/numeric/money → numeric`, `char/varchar/nchar/nvarchar → text/varchar`, `binary/varbinary/rowversion → bytea`, `uniqueidentifier → uuid`, `date → date`, `time → time`, `datetime/smalldatetime/datetime2 → timestamp`, and `datetimeoffset → timestamptz`.
- SQL Server decimal precision is limited to 28 digits in the pilot. PostgreSQL stores time to microsecond precision and `timestamptz` represents the instant in UTC. Key mappings must preserve exact values. Use `GENERATED BY DEFAULT` for a mapped PostgreSQL identity column. Exclude computed columns and unsupported types from mappings.
- Review [schema changes and recovery](docs/schema-evolution.md) before a source migration. Changes that bypass CDC, including partition switches, fall outside the replication contract. Keep direct writes and uncoordinated schema changes off the destination.

## Build and verify

```text
dotnet build DataReplicator.slnx
dotnet test DataReplicator.slnx
```

Supply `DR_TEST_SQLSERVER` and `DR_TEST_POSTGRES` connection strings for the full integration suite. Tests create and remove disposable databases and a temporary SQL Server login on those servers. Use development instances with CDC support and administrative test credentials.

See [performance and recovery testing](docs/qualification.md), [database failover qualification](docs/failover-qualification.md) and [replay performance](docs/replication-performance.md) for reproducible workloads and the scope of the checks.

### References

- [SQL Server CDC change table and command order](https://learn.microsoft.com/sql/relational-databases/system-tables/cdc-capture-instance-ct-transact-sql)
- [SQL Server snapshot isolation](https://learn.microsoft.com/sql/t-sql/statements/set-transaction-isolation-level-transact-sql)
- [Npgsql binary COPY](https://www.npgsql.org/doc/copy.html)
