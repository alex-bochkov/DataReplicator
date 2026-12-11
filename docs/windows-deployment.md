# Windows deployment and high availability

## Standalone application

DataReplicator uses ASP.NET Core Kestrel, not IIS. The win-x64 GitHub Actions artifact is self-contained and includes the .NET runtime. No IIS installation or separate .NET runtime is required. The web dashboard and replication workers run in the same executable.

For a server deployment, extract the artifact to a versioned directory such as C:\\Apps\\DataReplicator\\current. Set the service working directory to the application directory and keep the writable pipeline catalog in persistent storage. Supply endpoint credentials and Replication__OperatorPassword through a protected service environment or secret manager. Do not put credentials in appsettings.json.

Example elevated PowerShell after extraction:
```powershell
New-Service -Name DataReplicator -BinaryPathName '"C:\Apps\DataReplicator\current\DataReplicator.exe" --contentRoot "C:\Apps\DataReplicator\current"' -DisplayName 'DataReplicator' -StartupType Automatic
sc.exe failure DataReplicator reset= 86400 actions= restart/60000/restart/60000/restart/60000
Start-Service DataReplicator
```

Run the service under a dedicated least-privilege identity. Restrict access to the dashboard, use HTTPS via a reverse proxy or Kestrel TLS configuration, and protect credentials and persistent state. The default listener is loopback only.

## HA design, not yet production-ready

- Prefer two or more independent Windows service nodes in active/standby mode. Avoid relying on a shared local JSON file: move pipeline definitions and control-plane state into a durable, centrally accessible database before enabling automatic failover.
- Existing PostgreSQL session advisory locks prevent simultaneous processing of a pipeline under normal conditions. Test lock loss, stale connections, source failover, and split-brain before claiming HA.
- Keep distributor and target connection strings separate. They can reference different databases on the same PostgreSQL cluster or different clusters.
- Run a health-checked load balancer or reverse proxy for the dashboard; workers must be independently supervised. A Windows Failover Cluster generic-service resource is an alternative active/passive deployment, but its shared-state and service identity requirements must be addressed.
- Persist pipeline state and distributor commits outside individual Windows nodes. Back up both the distributor and target databases, and validate restore and replay.
- The current test workflow does not provision SQL Server/PostgreSQL; integration tests requiring DR_TEST_SQLSERVER and DR_TEST_POSTGRES are skipped without configured database services. Add dedicated database integration jobs before production approval.
- Publish artifacts are not automatically deployed to production. Add a protected, approval-gated deployment workflow after environment design is finalized.
