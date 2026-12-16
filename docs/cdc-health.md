# SQL Server CDC monitoring

The active node samples each SQL Server source alias used by a pipeline. Pipelines sharing an alias share the same observation. The monitor starts a sweep every 15 seconds, with up to eight concurrent checks and an eight-second deadline per source. Slow sweeps finish before another starts. Source probes run separately from replication and scheduler heartbeats.

## Permissions

DataReplicator reads the current database's CDC flag in `sys.databases`. For native scan activity and errors, the source account also needs read access to the CDC dynamic management views. Microsoft documents the following database permissions.

| SQL Server version | Permission |
| --- | --- |
| 2022 and later | `VIEW DATABASE PERFORMANCE STATE` |
| Earlier versions | `VIEW DATABASE STATE` |

These permissions allow access to additional database diagnostics. Have the DBA review them against local access policy. DataReplicator never grants permissions, installs a marker table, or changes SQL Server Agent jobs. If the account cannot query the views, the monitor reports unavailable telemetry separately from disabled CDC. Replication can still run with its existing read permissions.

## Interpreting a signal

- **Scan age** tracks progress of the native scanner, including changes to its current log position, scanned record count and consecutive empty scan count. During idle periods SQL Server can update a single scan row repeatedly. An old last user transaction alone does not indicate a stopped scanner.
- **Missing scans** after a restart, failover or a connection to a secondary start an observation window. If scans remain absent or stop progressing, scan age rises through the configured thresholds. The monitor infers a stall from lack of progress. Check the primary replica, Agent and capture schedule before restarting a job. Set thresholds above any intentional gaps between scans.
- **Capture latency** comes from the latest completed, nonempty, error-free scan when that scan is the current DMV row. Empty and in-progress scans have no latency sample. The aggregate row can retain an old latency across many quiet scans and is excluded.
- **Scan errors** include failed scans and errors newer than the last observed successful scan. SQL error message text is never collected. Use the numeric error code where available to investigate on the source.

See Microsoft Learn on [monitoring CDC](https://learn.microsoft.com/sql/relational-databases/track-changes/administer-and-monitor-change-data-capture-sql-server), [log scan sessions](https://learn.microsoft.com/sql/relational-databases/system-dynamic-management-views/change-data-capture-sys-dm-cdc-log-scan-sessions) and [CDC errors](https://learn.microsoft.com/sql/relational-databases/system-dynamic-management-objects/change-data-capture-sys-dm-cdc-errors).

## Character data

Map Unicode columns or verify that the code page for each mapped char/varchar column agrees with the SQL Server database and CDC change table. DataReplicator stops when it detects a conflicting code page. SQL Server can lose non-ASCII characters before the CDC reader ever sees them. A mismatched key can block an update, while a mismatched non-key value can silently corrupt data. See [Microsoft's CDC limitations](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/known-issues-and-errors-change-data-capture). Different sort orders still warrant a representative round-trip test. Review any existing affected streams and compare the actual source and target rows before resuming.
