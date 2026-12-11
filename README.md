# DataReplicator

DataReplicator is a .NET 10 Windows Service with a built-in Kestrel dashboard. It replicates SQL Server CDC changes to PostgreSQL and preserves source commit boundaries across the selected tables. It runs without IIS or a separately installed .NET runtime.

**Pilot status.** Review the [deployment guide](docs/windows-deployment.md), [distribution protocol](docs/distributor-architecture.md) and [recovery and qualification guide](docs/recovery.md) before using production data.

| Delivery | How it works | Outage budget |
| --- | --- | --- |
| PostgreSQL distributor | One publisher captures a source projection. Each subscriber applies it to a separate destination and owns a checkpoint. | Capture can continue during a target outage until the configured payload budget or actual storage is exhausted. |
| Direct | One worker reads CDC and writes to a single target. | SQL Server must retain all changes until that target catches up. |

## Set up a pilot

1. Use a writable SQL Server primary with CDC and its capture job running. SQL Server Agent must run for the standard CDC capture job. Enable `ALLOW_SNAPSHOT_ISOLATION` on the source database and use a SQL Server build whose CDC change tables expose `__$command_id`.
2. Run [sql/sql-server-marker.sql](sql/sql-server-marker.sql) as the setup DBA in the source database. Add the replication user to `data_replicator_cdc_reader`. Grant it `SELECT` on each mapped source table and its `cdc.<capture_instance>_CT` table. If a capture instance uses a separate CDC gating role, add the user to that role as well. The login needs visibility of the database and recovery-fork GUIDs in `sys.database_recovery_status`. The login must read the complete and unmasked source rows. The service writes only to the marker table on SQL Server.
3. Create the destination tables and their primary keys. Use a dedicated PostgreSQL role with `USAGE` on the destination schemas, CRUD on mapped tables, and permission to create temporary tables and the `data_replicator` schema with metadata tables. Destination application access should be read-only.
4. Prepare a PostgreSQL control database for the shared catalog and a distributor database for captured data. They may be the same database. Use a separate database for each target role. Grant the setup roles permission to create and maintain their respective schemas. Smaller installations can put these databases on one server.
5. Install the [Windows package](docs/windows-deployment.md) and open [the local dashboard](http://127.0.0.1:5155/). Select **Create a new catalog**, enter the control database and set an administrator password. Optionally set a separate operator password. Existing nodes retain their settings on restart. Install a standby by selecting **Join an existing catalog** on another server.
6. In **Connections**, save independent SQL Server source, PostgreSQL distributor and destination aliases. Test each connection. Select **Add pipeline**, choose a new stream, an existing subscription stream or direct delivery, and review the table and column mappings. Reuse a stream only for the same ordered source projection.
7. Check **Settings** for polling, timeouts, window limits, minimum retention and maximum retained payload per stream. Review each destination before confirming **Start snapshot**. Publication replaces all rows in the mapped target tables. Configure additional destinations separately and initialize each.
8. Verify the source head, distributed and applied checkpoints. Run **Validate rows** on a representative workload. Use **Cluster** to confirm the active worker, heartbeat and standby participation. Configure monitoring for the [health endpoints](docs/recovery.md).

Fresh installations require no command-line database parameters or JSON editing. Installations with existing host settings or a local pipeline file continue in legacy mode. Preserve their original catalog, target metadata and pipeline IDs. There is no automatic migration or live editing of existing mappings.

## Snapshot and ongoing replication

- Initialization briefly takes exclusive locks on the selected SQL Server tables, commits a token in a CDC-enabled marker table, and makes the first read in a single SQL Server SNAPSHOT transaction. It releases the write locks before loading any user data. The barrier times out if it cannot safely obtain the locks. Coordinate initialize, reinitialize, and validation with the source workload.
- The service bulk copies the snapshot to PostgreSQL temporary tables, replays CDC through a fixed capture head, and verifies stage row counts. Publication and the checkpoint share one PostgreSQL transaction. An interrupted initialization can be retried with a fresh snapshot.
- The service reads bounded CDC windows and uses command IDs to order changes within each source commit. It keeps before and after images together when applying an update, including when the primary key changes. A missing or ambiguous image, failed write, or oversized source transaction preserves the checkpoint. The dashboard displays the failed LSN.
- **Pause** stops after the current source commit. **Resume** starts from the stored checkpoint. The capture job continues on SQL Server during a pause. In distributed mode the publisher also continues, and the paused target pins unacknowledged changes. If CDC retention overtakes capture, check the recovery procedure. A change to source lineage may require a new stream and separate target migration.
- **Validate rows** compares both sides at a new marker. It counts missing and extra rows across mapped columns, including mismatches with equal row counts. This reads all mapped data and can be expensive for large tables.
- The dashboard shows capture head age and apply lag from the same SQL Server clock. An idle source can have an older capture head. The per-table pending count covers the current bounded window.

Use **Settings** to tune transaction, row and memory limits for large source transactions. A window shrinks only at a commit boundary. A transaction larger than the configured limits requires raising the limits and retrying. Keep enough CDC retention for the longest expected initialization, validation, and service outage.

## Supported mappings

- Tables need captured, non-null primary keys. Composite keys are supported. A pipeline maps one capture instance per source table.
- Destinations are ordinary PostgreSQL tables with compatible primary keys and column types. Destination foreign keys that reference selected tables must stay within the same pipeline and use `NO ACTION`. Make cycles deferrable. Avoid enabled user triggers, rewrite rules, and row security on the destination.
- Arrow notation below describes source to destination types. `bit → boolean`, `tinyint/smallint → smallint`, `int → integer`, `bigint → bigint`, `real/float → real/double precision`, `decimal/numeric/money → numeric`, `char/varchar/nchar/nvarchar → text/varchar`, `binary/varbinary/rowversion → bytea`, `uniqueidentifier → uuid`, `date → date`, `time → time`, `datetime/smalldatetime/datetime2 → timestamp`, and `datetimeoffset → timestamptz`.
- SQL Server decimal precision is limited to 28 digits in the pilot. PostgreSQL stores time to microsecond precision and `timestamptz` represents the instant in UTC. Key mappings must preserve exact values. Use `GENERATED BY DEFAULT` for a mapped PostgreSQL identity column. Exclude computed columns and unsupported types from mappings.
- Coordinate DDL with a paused pipeline. SQL Server partition switches and other operations that bypass CDC are outside the replication contract. Keep destination schema changes and direct destination writes out of normal replication.

If a service crash leaves old marker tokens in `dbo.DataReplicatorMarker`, the source DBA can delete tokens whose UTC `CreatedAt` is well outside any running operation. Marker rows do not participate in user-table replication.

## Build and verify

```text
dotnet build DataReplicator.slnx
dotnet test DataReplicator.slnx
```

Supply `DR_TEST_SQLSERVER` and `DR_TEST_POSTGRES` connection strings for the full integration suite. Tests create and remove disposable databases and a temporary SQL Server login on those servers. Use development instances with CDC support and administrative test credentials.

### References

- [SQL Server CDC change table and command order](https://learn.microsoft.com/sql/relational-databases/system-tables/cdc-capture-instance-ct-transact-sql)
- [SQL Server snapshot isolation](https://learn.microsoft.com/sql/t-sql/statements/set-transaction-isolation-level-transact-sql)
- [Npgsql binary COPY](https://www.npgsql.org/doc/copy.html)
