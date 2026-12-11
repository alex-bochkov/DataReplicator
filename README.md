# DataReplicator

DataReplicator is a .NET 10 service for replicating selected SQL Server CDC tables to PostgreSQL. The Razor Pages dashboard provides connection tests, table and column mappings, capture and apply lag, checkpoints, retention watermarks, and per-table load and validation progress.

Each pipeline reads one SQL Server database and applies each source commit in order. The changes across all selected tables and the commit LSN are saved in one PostgreSQL transaction. A worker resuming after a lost connection reads the committed checkpoint before processing additional changes. Independent pipelines can run concurrently.

## Set up a pilot

1. Use a writable SQL Server primary with CDC and its capture job running. SQL Server Agent must run for the standard CDC capture job. Enable `ALLOW_SNAPSHOT_ISOLATION` on the source database and use a SQL Server build whose CDC change tables expose `__$command_id`.
2. Run [sql/sql-server-marker.sql](sql/sql-server-marker.sql) as the setup DBA in the source database. Add the replication user to `data_replicator_cdc_reader`. Grant it `SELECT` on each mapped source table and its `cdc.<capture_instance>_CT` table. If a capture instance uses a separate CDC gating role, add the user to that role as well. The login needs visibility of the database and recovery-fork GUIDs in `sys.database_recovery_status`. The login must read the complete and unmasked source rows. The service writes only to the marker table on SQL Server.
3. Create the destination tables and their primary keys. Use a dedicated PostgreSQL role with `USAGE` on the destination schemas, CRUD on mapped tables, and permission to create temporary tables and the `data_replicator` schema with metadata tables. Destination application access should be read-only.
4. Configure the endpoint aliases and operator password using the host's secret store or environment. Do not put credentials in the pipeline catalog. The following PowerShell shows the configuration names and launch command.

   ```powershell
   $env:Replication__Sources__PilotSql = 'Server=sql.example;Database=Pilot;Integrated Security=True;Encrypt=True'
   $env:Replication__Targets__PilotPg = 'Host=pg.example;Database=pilot;Username=replicator;SSL Mode=VerifyFull'
   # Supply Replication__OperatorPassword and PostgreSQL credentials through the service host.
   dotnet run --project src/DataReplicator
   ```

5. Open [the local dashboard](http://127.0.0.1:5155). Add a pipeline, choose the endpoint aliases, discover captures, and map the columns. The operator password must contain 16 to 512 characters. The default listener is loopback. Use TLS and restricted network access if hosting it remotely.
6. Review the mapped destinations and select **Start snapshot**. The operation replaces the rows in all mapped target tables after the snapshot and staging catch-up succeed. Use a pilot database or an agreed maintenance window when existing rows matter.

The app saves mappings to `data/pipelines.json` by default. Keep this file and the destination `data_replicator` schema across deployments. To change a mapping, stop the service, edit the catalog, restart, and reinitialize the affected pipeline. Keep pipeline IDs stable. Target ownership is persisted by pipeline ID to prevent overlapping writers.

## Snapshot and ongoing replication

- Initialization briefly takes exclusive locks on the selected SQL Server tables, commits a token in a CDC-enabled marker table, and makes the first read in a single SQL Server SNAPSHOT transaction. It releases the write locks before loading any user data. The barrier times out if it cannot safely obtain the locks. Coordinate initialize, reinitialize, and validation with the source workload.
- The service bulk copies the snapshot to PostgreSQL temporary tables, replays CDC through a fixed capture head, and verifies stage row counts. Publication and the checkpoint share one PostgreSQL transaction. An interrupted initialization can be retried with a fresh snapshot.
- The service reads bounded CDC windows and uses command IDs to order changes within each source commit. It keeps before and after images together when applying an update, including when the primary key changes. A missing or ambiguous image, failed write, or oversized source transaction preserves the checkpoint. The dashboard displays the failed LSN.
- **Pause** stops after the current source commit. **Resume** starts from the stored checkpoint. The capture job continues on SQL Server during a pause. If retention overtakes the checkpoint, the capture lineage changes, or conflicting schema changes are detected, start a new snapshot.
- **Validate rows** compares both sides at a new marker. It counts missing and extra rows across mapped columns, including mismatches with equal row counts. This reads all mapped data and can be expensive for large tables.
- The dashboard shows capture head age and apply lag from the same SQL Server clock. An idle source can have an older capture head. The per-table pending count covers the current bounded window.

Tune `Replication__WindowTransactions`, `Replication__WindowRows`, and `Replication__WindowMiB` for large source transactions. A window shrinks only at a commit boundary. A transaction larger than the configured limits requires raising the limits and retrying. Keep enough CDC retention for the longest expected initialization, validation, and service outage.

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

Supply `DR_TEST_SQLSERVER` and `DR_TEST_POSTGRES` connection strings for the integration test. The test creates and removes disposable databases and a temporary SQL Server login on those servers. Use development instances with CDC support and administrative test credentials.

### References

- [SQL Server CDC change table and command order](https://learn.microsoft.com/sql/relational-databases/system-tables/cdc-capture-instance-ct-transact-sql)
- [SQL Server snapshot isolation](https://learn.microsoft.com/sql/t-sql/statements/set-transaction-isolation-level-transact-sql)
- [Npgsql binary COPY](https://www.npgsql.org/doc/copy.html)
