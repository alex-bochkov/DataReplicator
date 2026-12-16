# Database failover qualification

Run the **Database failover** workflow or, from the repository root on Linux with Docker and the .NET 10 SDK, run each drill separately.

```sh
dotnet build src/DataReplicator -c Release
python3 -u .github/scripts/database-failover.py sqlserver-ag
python3 -u .github/scripts/database-failover.py postgres
```

Each drill provisions isolated containers, random credentials and a new service profile. The scripts never accept existing server addresses. Only the fixture administrator can create objects and generate writes in SQL Server. The service uses the same restricted CDC login as the dashboard smoke test.

- The SQL Server 2025 drill creates a synchronous two-replica availability group, seeds the secondary and checks synchronization. It takes the original primary offline before the manual role change. The fixture resumes the former primary as a secondary, waits for both replicas to synchronize, starts the capture job on the promoted replica and switches the test listener. It does not establish how quickly CDC will advance with a secondary still disconnected. See [Microsoft's Linux manual role change procedure](https://learn.microsoft.com/en-us/sql/linux/business-continuity/availability-groups/configure-read-scale). This exercises AG data movement, driver reconnection and capture continuity. It does not exercise Windows clustering, DNS propagation, automatic quorum decisions or the production job scheduler.
- The PostgreSQL 17 drill seeds a physical standby with pg_basebackup. The control, distributor and destination databases share this test cluster. After checking synchronous replication and replay of the ledger, the test kills the primary, promotes the standby and redirects a local TCP listener. This interrupts all three pools while the service remains running.
- Each drill requires all 128 committed ledger records, absence of the rolled-back sentinel, a post-promotion update, matching destination checkpoint and distributor acknowledgement and exactly one snapshot. The measured interval runs from the start of the role change through observation of that new update on the target. The test fails at 60 seconds or longer.

In production, independently verify single-writer fencing, listener routing, matching login SIDs, CDC job ownership, replication durability and recovery times with your deployment's cluster manager. Stop and investigate any changed recovery fork, missing CDC interval, conflicting checkpoint or failed data comparison. Do not override an integrity check to satisfy a time objective.

## Source identity on upgrade

Standalone databases retain their existing database GUID binding. For availability groups, capture now binds to the group database ID and verifies the writable primary. Synchronized replicas can have different physical database GUIDs. Both modes still require the same recovery fork, ordered capture metadata, CDC retention and checkpoint continuity. A different AG database ID, removal from the group or a changed fork requires review.

Before upgrading an existing AG subscription bound to a physical GUID, plan a new stream and fresh destination snapshot. An old physical GUID alone cannot prove group membership. Preserve the original stream, target and checkpoints for rollback until you verify the replacement. Never edit a signature or mark a missing CDC interval as delivered.
