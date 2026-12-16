# Incremental reconciliation

Open **Settings > Incremental reconciliation** as an administrator. Start with an interval of 5 minutes and 500 keys per side on the pilot. Check source version store, CPU, target temporary storage and replication lag before increasing the page size. The schedule is off by default. Zero minutes disables new checks. Host-managed installations use `ReconciliationMinutes` (0 to 1,440) and `ReconciliationRows` (1 to 100,000) under Replication.

**Reconciliation** shows the latest attempt on each pipeline. Choose a pipeline for its last 100 completed pages, checkpoints, pass numbers and unresolved tables. Missing means absent on the destination. Extra means absent on the source. Changed means equal key with at least one different mapped value, including a difference between NULL and a value. A page counts each selected key once. Keys can recur on different pages, so adding page counts cannot give an exact table-wide discrepancy count.

A mismatch raises a critical incident. Review direct destination writes, the pipeline, endpoint identity and the checkpoint. Run **Validate rows** on the pipeline for a full comparison before planning repair. A mismatch remains open until a complete subsequent clean incremental pass on that table. An incomplete check raises a separate warning and keeps the previous cursor. Retry follows the normal interval. The checker never repairs data, advances the live checkpoint, acknowledges the distributor, writes to SQL Server or marks a full validation complete.

## Scheduling and coverage

The current scheduler leader runs at most two checks at once, with at most one per pipeline. It skips pipelines that are paused, waiting on a user action, unhealthy or behind. Each eligible pipeline rotates to the next table after each completed page. The interval starts at completion. Its minimum wall time for one pass of a particular table, in minutes, is approximately

```text
ceiling(max(source_rows, target_rows) / keys_per_side) * number_of_mappings * interval_minutes
```

For a single 100-million-row table, 100,000 keys per side and a 1-minute interval require at least 1,000 minutes, or 16 hours and 40 minutes. Allow additional time for each comparison, lag, queued jobs and retries. A continuously behind pipeline may never become eligible. Each page has its own checkpoint. Drift behind a cursor can take until the next pass to detect. Use full validation for a single point-in-time guarantee.

## Consistency and resource use

- Independent descending keyset scans use each database's own key order. Their union includes target-only rows and accommodates different UUID, composite key and collation ordering. Each SQL lookup uses at most 2,000 parameters. Batches stream into keyed PostgreSQL temporary tables.
- A read-only SQL Server snapshot starts between two CDC boundaries. The regular worker continues applying. Once it reaches or passes the upper boundary, the checker reads its actual checkpoint and target rows in one repeatable-read transaction. It reconciles the private snapshot through that exact checkpoint with ordered CDC images, including key changes. Signal loss, a retention gap, a changed binding, a row exceeding the large-value memory budget or an expired deadline aborts the comparison.
- Each active check can open two additional SQL Server connections and one target connection independent of the replication pools. The overall deadline is the sum of CDC progress and command timeouts. Allow for SQL version history, PostgreSQL temporary tables, and CDC overlap on a busy table. Reduce page size if resource pressure is high. Disabling the schedule allows an in-flight check to finish.
- On first use the service creates `data_replicator.reconciliation` on the target. It needs the normal metadata DDL and temporary table privileges. Progress and results commit together. A changed binding starts a fresh scan. Protect the table and backups like the mapped data because the two resume keys per table can contain sensitive values. The browser, alert details and cluster status expose counts and table names without key contents.
