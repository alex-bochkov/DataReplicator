# Independent restore rehearsal

The Linux database test uses the Release service, a read-only SQL Server CDC login, a separate fixture writer and three disposable PostgreSQL databases. A separate control catalog keeps the service binding and recovery audit available while the target or distributor is restored.

Run `bash .github/scripts/integration-tests.sh` from the repository root with the prerequisites in [Replication qualification](qualification.md). The rehearsal expects the disposable containers and credentials created by that script. It does not accept production connection strings. The runner passes the container IDs and mapped port to the following command inside the test environment.

```bash
python3 .github/scripts/restore-rehearsal.py \
  --postgres-container "$pg" --port "${pg_address##*:}" --sql-container "$sql"
```

## Scenarios

1. **Capture a consistent baseline.** Stop the service after the first acknowledged snapshot. Clone each stopped PostgreSQL database with `CREATE DATABASE ... TEMPLATE` to retain the mapped relation identities, ownership, state and rows together. Restart and replicate the dashboard smoke ledger, including a rollback.
2. **Restore only the target.** The restored destination is behind its acknowledgement. Check that automatic delivery blocks. Through the administrator wizard, pause, verify a wrong confirmation name is rejected, confirm the real pipeline name and repair the distributor acknowledgement. The checkpoint and target rows must stay unchanged and a repair request must appear in the control audit. Resume, compare the replayed ledger and run a fresh full validation.
3. **Restore only the distributor.** A test session temporarily holds the publisher advisory lock. This lets the subscriber observe the older stream before CDC can catch up. The wizard must block recovery. Release the lock and verify that recapture alone cannot clear the persisted mismatch. Restore the compatible distributor, confirm the paused checkpoint through the wizard, resume, replicate a new write and validate again. Both scenarios must finish with the original snapshot count.

The test never writes a checkpoint or issues a repair outside the application. It logs timings and outcomes without row values, passwords or wizard tickets. Any failed assertion or timeout fails the run. Cleanup stops the test service and drops the generated databases.

These timings measure scripted database switches and wizard actions in a disposable cluster. Separate deployment exercises must cover physical backup retrieval, WAL replay, cluster loss, key restoration and actual recovery objectives. A logical dump and reload can change PostgreSQL relation identifiers and invalidate the saved binding.
