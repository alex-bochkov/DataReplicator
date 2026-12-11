# PostgreSQL distributor architecture (implementation in progress)

## Deployment modes

- Small: distributor and target use distinct connection strings and **distinct PostgreSQL databases**, which may reside on the same PostgreSQL server/cluster.
- Large: distributor uses a separate PostgreSQL cluster from one or more target clusters.
- Never infer distributor connection details from target configuration. Use an independent secret and pool.

## Data path

SQL Server CDC -> capture worker -> PostgreSQL distributor -> independent apply worker(s) -> PostgreSQL target(s).

One source stream stores ordered, immutable source commits. Multiple consumers subscribe to a stream, each with a separate destination and checkpoint. Preserve the existing direct path until the distributor path has completed integration and fault-injection testing.

## Correctness invariants

1. Capture the entire source transaction, including ordered changes across tables, before acknowledging its commit LSN.
2. Insert the immutable transaction and advance the distributor capture checkpoint in the **same distributor transaction**.
3. On restart, replay from the last durable distributor capture LSN. Duplicate commit LSNs must have identical payload digests; reject mismatches.
4. Apply one source transaction and its authoritative destination checkpoint atomically in the target database. Replaying a previously committed transaction must be harmless.
5. The distributor consumer cursor cannot replace the authoritative destination checkpoint, because the databases do not share a transaction.
6. Enforce one active capture owner per stream and one active apply owner per destination, with fencing and leases tested under network partitions.
7. Prevent retention cleanup while any enabled consumer needs the data. Alert before capacity/retention limits; never silently discard outstanding transactions.
8. Verify source database identity, recovery fork, CDC capture lineage, schema signature, and LSN continuity. Fail closed on gaps.
9. A distributor outage must halt source checkpoint progress. A target outage must not halt capture while distributor capacity and CDC retention remain sufficient.
10. Reinitialization must establish a new snapshot barrier without exposing mixed-generation target data.

## Delivery stages

1. Distributor schema and separate connection configuration, including credentials and deployment documentation.
2. Durable capture publisher with bounded batches, immutable transaction serialization, atomic capture checkpoint, and restart tests.
3. Target subscriber with independent destination checkpoint, idempotent replay, ownership fencing, and multi-target tests.
4. Distributor retention, capacity quotas, backpressure, failover and fault-injection tests.
5. Dashboard: capture lag, distributor backlog, per-consumer apply lag, retention headroom, replay and reconciliation controls.

## Limitations

The SQL schema is an initial storage contract, not a completed distributor service. JSONB is a first-pass envelope; large binary payloads and throughput need benchmarking, and a versioned binary payload format may be preferable. Source CDC retention must still exceed the worst-case capture outage. A shared PostgreSQL server is operationally convenient but is a shared failure domain.
