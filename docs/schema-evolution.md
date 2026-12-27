# Schema changes during replication

DataReplicator copies a defined set of columns from an existing SQL Server CDC capture. It reads the source without creating or changing captures or executing source DDL on PostgreSQL.

A confirmed snapshot creates any missing mapped tables in existing PostgreSQL schemas. Saving a pipeline tests creation and rolls it back. The snapshot uses the selected destination names, mapped column types, nullability and ordered primary key. Existing definitions must pass compatibility checks. A failed snapshot rolls back table creation along with the target rows and checkpoint. If a table is lost during replication, review the cause and the mapping before starting a new snapshot. Normal replay never creates a replacement table from a partial change history.

## What happens today

The publisher checks the database lineage, mapped capture metadata and CDC DDL history before accepting a window. An incompatible binding or pending DDL can stop a whole window, including changes earlier in that window. The checkpoint stays at the last accepted position. Subscribers can still drain earlier durable records if their own bindings remain valid. Even a change outside the mapped columns may require review.

For distributed pipelines, open **Review source schema** as an administrator. The distributor stores distinct observations in `data_replicator_distributor.schema_reviews`. Check the last accepted position, earliest available pending DDL LSN per affected capture and current metadata. The page shows the latest 20 observations, including historical findings. It identifies columns outside CDC, including any previously excluded columns. History can be incomplete if metadata is unavailable. Compare against the source owner's migration record. Direct delivery stops on drift without a distributor review history.

## Recovery decisions

| Observation | Action |
| --- | --- |
| New column outside the capture | Keep the previous projection if acceptable. SQL Server does not add the column to the existing capture automatically. Adding a target column alone cannot provide its values. If no existing capture includes the column, replication of that field is blocked under the read-only policy. |
| New field exposed by another existing capture | Prepare a new stream with that capture, updated mappings and separate compatible target tables. Snapshot the new projection to backfill old rows. |
| Column rename or removal, type or nullability change, primary key or capture replacement | Verify data conversion, keys, constraints and every consumer. Use an approved PostgreSQL migration and a replacement stream if the source binding changed. Never infer a rename or drop a column automatically. |
| DDL with unchanged binding and projection | Verify the business impact before confirming any replacement snapshots. For a blocked range on unchanged lineage, the publisher can rebase only after every enabled consumer acknowledges a replacement snapshot beyond the old position. |
| Indexes, defaults, triggers, procedures and permissions | Manage these separately with the destination database owner. Check destination compatibility before resuming. |

Keep SQL Server CDC retention and distributor capacity under observation during a blocked window. Pausing subscribers alone does not stop capture. Preserve the last good target and distributor backups. A replacement snapshot establishes current state. It cannot recover individual transactions that are no longer retained or were bypassed during reinitialization. Escalate any history requirement before reinitializing.

For a replacement stream, use new pipeline IDs and unowned destination tables. Verify the catch-up position and run **Validate rows** on each destination before switching readers. Keep the previous destination available for rollback and account for retained data on the old stream. Never edit LSNs or delete pending records to cross a schema change.

## Next step for automated migrations

Introduce versioned column mappings with effective LSNs, subscriber-specific PostgreSQL migration previews and an approval log. Apply only reviewed, compatible changes at a transaction boundary, persisting the schema version and destination checkpoint atomically. Require a verified backfill for new columns. Keep key changes, narrowing conversions, renames and destructive operations under manual control. Changes to existing table definitions still require a manual migration.

## SQL Server references

- [CDC capture instances and DDL](https://learn.microsoft.com/sql/relational-databases/track-changes/about-change-data-capture-sql-server)
- [CDC DDL history](https://learn.microsoft.com/sql/relational-databases/system-tables/cdc-ddl-history-transact-sql)
