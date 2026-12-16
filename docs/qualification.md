# Replication qualification

Run `bash .github/scripts/integration-tests.sh` from the repository root on a Linux test host with Docker, .NET 10, OpenSSL and Python 3. This starts disposable SQL Server 2025 Developer with SQL Agent and PostgreSQL 17 containers. The script accepts the SQL Server container EULA and removes the containers on exit. It does not use saved connections. Use a host approved for these images and license terms.

The script runs the integration tests, the two-node dashboard smoke, a fresh qualification workload and an [independent restore rehearsal](restore-rehearsal.md). The GitHub Actions `database-test-results` artifact contains the test reports and `TestResults/qualification.json`. An interrupted run leaves the last phase and completed measurements marked incomplete. A green short run verifies the tested workload only.

## What the qualification workload checks

The Release service is configured through its HTTP dashboard. Its SQL Server login can read the mapped source and CDC records but cannot write to the source. A separate fixture login submits a numbered transaction containing two permanent inserts, one transient insert and delete, and a timestamped update. Each batch also includes an intentional rollback.

1. Under normal load the runner writes a batch, waits for delivery and repeats until **both** configured minimums are met. This is a closed-loop throughput test. The rate includes SQL Server CDC latency, the app's polling interval, and the test client's time to observe delivery.
2. The runner disables connections to the disposable target, terminates that database's existing sessions, and continues writing in batches at approximately the baseline rate. It checks the entire backlog is durable at the distributor before reopening connections. Drain time includes reconnection and retry backoff. The report splits this into the time to first observed commit and the remaining drain time. The first interval includes reconnect, application of the first transaction and polling. Both observations use a 250 ms polling interval. A small backlog can finish within one poll. The catch-up ratio compares observed drain throughput with normal throughput.
3. For each restart it selects a seeded random commit within a new batch. A test-only checkpoint trigger stalls the PostgreSQL session after the row changes and checkpoint write. The runner checks that the pending writes are invisible, kills the service, terminates that stalled backend, verifies rollback and starts the same profile. Recovery time includes replay to the end of the batch.
4. The runner checks every source sequence, both row values, exact cardinality, commit order, checkpoint LSN progression, absence of rolled-back data, and the final distributor acknowledgement. The trigger records whether each transaction's two inserted rows, updated row and checkpoint share the PostgreSQL transaction ID. It adds measurement overhead.

Latency uses the SQL Server UTC timestamp just before commit and the PostgreSQL clock in the checkpoint trigger just before target commit. It approximates application latency on this single host and excludes the final target commit flush. The report gives normal-load p50, p95, p99 and extrema separately from outage and recovery. Use identical host, images, batch size, seed and settings for comparisons.

## Longer qualification runs

Override the integer settings below on the **test runner**. For example, a longer manual run on a dedicated, adequately sized host can use

```bash
DR_QUALIFY_SECONDS=604800 DR_QUALIFY_CHANGES=100000000 \
DR_QUALIFY_BATCH=1000 DR_QUALIFY_KILLS=100 \
DR_QUALIFY_OUTAGE_SECONDS=86400 DR_QUALIFY_TIMEOUT=86400 \
DR_QUALIFY_MAX_P95_MS=10000 DR_QUALIFY_MIN_CATCHUP_X=3 \
DR_QUALIFY_MAX_RESTART_SECONDS=60 bash .github/scripts/integration-tests.sh
```

This runs the outage and restarts **after** the normal soak. It can take more than eight days. Reserve space for growing source and target ledgers, CDC, logs, audit rows, sorting and distributor retention. The default distributor payload budget applies. Choose a workload that fits this budget for the entire outage. An undersized budget can block capture and fail the backlog check. Long trials belong on a dedicated runner, outside the 25-minute pull request job.

| Variable after DR_QUALIFY_ | Default | Meaning |
| --- | ---: | --- |
| SEED | 104729 | Deterministic crash positions |
| BATCH | 128 | Transactions per write batch, 1 to 5,000 |
| SECONDS | 0 | Minimum normal-load duration, at least one batch |
| CHANGES | 0 | Minimum normal-load logical mutations, five per transaction |
| OUTAGE_SECONDS | 5 | Minimum target outage, at least one batch |
| KILLS | 2 | Interrupted apply attempts, at least one |
| TIMEOUT | 180 | Seconds per delivery, backlog or interruption wait |
| MIN_TPS | 0 | Minimum normal transactions per second |
| MAX_P95_MS | 0 | Maximum normal p95 latency |
| MIN_CATCHUP_X | 0 | Minimum drain throughput as a multiple of normal throughput |
| MAX_RESTART_SECONDS | 0 | Maximum service restart and batch recovery time |

Zero disables a performance threshold. Correctness checks always run. The restart scenario measures process loss with an in-flight target transaction. SQL Server AG and PostgreSQL primary switchovers, physical backup retrieval and production capacity need separate qualification.
