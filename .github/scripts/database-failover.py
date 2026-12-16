"""Real replica promotions using only databases created inside this test."""
import argparse
import contextlib
import importlib.util
import os
from pathlib import Path
import secrets
import select
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("dashboard", Path(__file__).with_name("dashboard-smoke.py"))
ui = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ui)


def docker(*args, stdin=None, timeout=120, quiet=False):
    result = subprocess.run(["docker", *args], text=True, input=stdin, timeout=timeout,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if result.returncode:
        if not quiet:
            print(result.stdout[-2000:] if not stdin else result.stdout[-1000:])
        raise RuntimeError(f"docker {args[0]} failed")
    return result.stdout.strip()


def ready(probe, label):
    def attempt():
        try:
            return probe()
        except RuntimeError:
            return False
    ui.wait_for(attempt, label, 150)


class Forward(socketserver.BaseRequestHandler):
    """A stable client port, independent of either database's mapped port."""
    def handle(self):
        route = self.server.route
        try:
            with socket.create_connection(("127.0.0.1", route[0]), timeout=10) as backend:
                while self.server.route is route:
                    for source in select.select([backend, self.request], [], [], .2)[0]:
                        data = source.recv(65536)
                        if not data:
                            return
                        (backend if source is self.request else self.request).sendall(data)
        except OSError:
            return


class Listener(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, cleanup, container, port):
        super().__init__(("127.0.0.1", 0), Forward)
        self.port = self.server_address[1]
        self.backend_port = port
        self.move(container)
        threading.Thread(target=self.serve_forever, daemon=True).start()
        cleanup.callback(self.server_close)
        cleanup.callback(self.shutdown)

    def move(self, container):
        self.route = (int(docker("port", container, f"{self.backend_port}/tcp").split(":")[-1]),)


class Lab:
    def __init__(self, cleanup):
        self.cleanup = cleanup
        self.network = docker("network", "create", "dr-" + secrets.token_hex(8))
        cleanup.callback(docker, "network", "rm", self.network)
        for key in ("MSSQL_SA_PASSWORD", "POSTGRES_PASSWORD"):
            os.environ[key] = "Lab!" + secrets.token_hex(18) + "1"
            print("::add-mask::" + os.environ[key])

    def start(self, host, port, *args):
        container = docker("run", "-d", "--hostname", host, "--network", self.network,
                           "--network-alias", host, "-p", f"127.0.0.1::{port}", *args, timeout=300).splitlines()[-1]
        self.cleanup.callback(docker, "rm", "-fv", container)
        return container

    def sql_server(self, host):
        instance = self.start(host, 1433, "-e", "ACCEPT_EULA=Y", "-e", "MSSQL_PID=Developer",
                              "-e", "MSSQL_AGENT_ENABLED=true", "-e", "MSSQL_ENABLE_HADR=1",
                              "-e", "MSSQL_SA_PASSWORD", "-e", "MSSQL_MEMORY_LIMIT_MB=2048",
                              "mcr.microsoft.com/mssql/server:2025-latest")
        ready(lambda: sql(instance, "SELECT COUNT(*) FROM msdb.dbo.syssessions "
                          "WHERE SERVERPROPERTY('IsHadrEnabled')=1", quiet=True) not in ("", "0"),
              "SQL Agent / Always On startup")
        return instance

    def pg(self):
        self.active = self.start("pga", 5432, "-e", "POSTGRES_PASSWORD", "postgres:17")
        ready(lambda: docker("exec", self.active, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", quiet=True),
              "PostgreSQL primary")
        return self.active

    def query(self, statement, database_name="postgres"):
        return docker("exec", self.active, "psql", "-XAtq", "-U", "postgres", "-v", "ON_ERROR_STOP=1",
                      "-d", database_name, "-c", statement)

    def switch_pg(self, listener, pipe):
        primary = self.active
        docker("exec", "-u", "postgres", primary, "sh", "-ec",
               """echo 'host replication postgres samenet scram-sha-256' >> "$PGDATA/pg_hba.conf" """)
        self.query("SELECT pg_reload_conf()")
        replica = self.start("pgb", 5432, "-u", "postgres", "-e", "POSTGRES_PASSWORD", "postgres:17",
                             "sh", "-ec", """export PGPASSWORD="$POSTGRES_PASSWORD"
                             pg_basebackup -h pga -U postgres -D /tmp/replica -X stream -R -c fast
                             exec postgres -D /tmp/replica""")
        def standby(query):
            return docker("exec", replica, "psql", "-XAtq", "-U", "postgres", "-v", "ON_ERROR_STOP=1",
                          "-c", query, quiet=True)
        try:
            ready(lambda: standby("SELECT pg_is_in_recovery()") == "t", "Streaming standby startup")
        except TimeoutError:
            print(docker("logs", "--tail", "25", replica))
            raise
        self.query("ALTER SYSTEM SET synchronous_standby_names = '*'")
        self.query("SELECT pg_reload_conf()")
        ready(lambda: self.query("SELECT count(*) FROM pg_stat_replication WHERE sync_state='sync'") == "1",
              "Synchronous standby")
        pipe.write_ledger()
        pipe.verify_ledger("handoff")
        position = self.query("SELECT pg_current_wal_flush_lsn()")
        ready(lambda: standby(f"SELECT pg_last_wal_replay_lsn() >= '{position}'::pg_lsn") == "t", "WAL replay")
        print("Standby replayed the ledger. Stopping the original PostgreSQL writer.")
        start = time.monotonic()
        docker("kill", primary)
        ui.check(standby("SELECT pg_promote(true, 30)") == "t", "Promotion failed")
        self.active = replica
        listener.move(replica)
        return start


def sql(instance, statement, database="master", quiet=False):
    os.environ["SQLCMDPASSWORD"] = os.environ["MSSQL_SA_PASSWORD"]
    return docker("exec", "-i", "-e", "SQLCMDPASSWORD", instance, "/opt/mssql-tools18/bin/sqlcmd",
                  "-S", "localhost", "-U", "sa", "-d", database, "-C", "-b", "-h", "-1", "-W",
                  "-l", "5", "-t", "90", stdin="SET NOCOUNT ON;\nGO\n" + statement + "\nGO\n", quiet=quiet)


class Probe(ui.PipelineProbe):
    def sql(self, statement, master=False):
        # This AG and its members are removed as a unit by the container cleanup.
        if statement.startswith(f"ALTER DATABASE [{self.name}] SET SINGLE_USER"):
            return
        sql(self.sql_container, statement, "master" if master else self.name)


def create_group(a, b, pipe):
    key = "Lab1!" + secrets.token_hex(24)
    print("::add-mask::" + key)
    sql(a, f"""CREATE MASTER KEY ENCRYPTION BY PASSWORD = '{key}';
        CREATE CERTIFICATE partner WITH SUBJECT='ci partners';
        BACKUP CERTIFICATE partner TO FILE='/tmp/partner.cer'
          WITH PRIVATE KEY(FILE='/tmp/partner.pvk', ENCRYPTION BY PASSWORD='{key}');""")
    with tempfile.TemporaryDirectory() as scratch:
        for filename in ("partner.cer", "partner.pvk"):
            docker("cp", f"{a}:/tmp/{filename}", scratch)
            docker("cp", f"{scratch}/{filename}", f"{b}:/tmp/{filename}")
            docker("exec", "-u", "0", b, "chown", "mssql", f"/tmp/{filename}")
    sql(b, f"""CREATE MASTER KEY ENCRYPTION BY PASSWORD = '{key}';
        CREATE CERTIFICATE partner FROM FILE='/tmp/partner.cer'
          WITH PRIVATE KEY(FILE='/tmp/partner.pvk', DECRYPTION BY PASSWORD='{key}');""")
    for server in (a, b):
        sql(server, """CREATE ENDPOINT hadr STATE=STARTED AS TCP (LISTENER_PORT=5022)
            FOR DATABASE_MIRRORING (ROLE=ALL, AUTHENTICATION=CERTIFICATE partner,
            ENCRYPTION=REQUIRED ALGORITHM AES);""")
    sid = sql(a, f"SELECT CONVERT(varchar(180),SUSER_SID('{pipe.reader}'),1)")
    sql(b, f"CREATE LOGIN [{pipe.reader}] WITH PASSWORD='{pipe.password}', SID={sid}")
    sql(a, f"""ALTER DATABASE [{pipe.name}] SET RECOVERY FULL;
        BACKUP DATABASE [{pipe.name}] TO DISK='/tmp/fixture.bak';""")
    sql(a, """CREATE AVAILABILITY GROUP dr_ag WITH (CLUSTER_TYPE=NONE)
        FOR REPLICA ON
        N'sqla' WITH (ENDPOINT_URL='TCP://sqla:5022', AVAILABILITY_MODE=SYNCHRONOUS_COMMIT,
            FAILOVER_MODE=MANUAL, SEEDING_MODE=AUTOMATIC),
        N'sqlb' WITH (ENDPOINT_URL='TCP://sqlb:5022', AVAILABILITY_MODE=SYNCHRONOUS_COMMIT,
            FAILOVER_MODE=MANUAL, SEEDING_MODE=AUTOMATIC);""")
    sql(b, "ALTER AVAILABILITY GROUP dr_ag JOIN WITH (CLUSTER_TYPE=NONE)")
    sql(b, "ALTER AVAILABILITY GROUP dr_ag GRANT CREATE ANY DATABASE")
    sql(a, f"ALTER AVAILABILITY GROUP dr_ag ADD DATABASE [{pipe.name}]")
    ready(lambda: sql(a, "SELECT COUNT(*) FROM sys.dm_hadr_database_replica_states "
                     "WHERE is_local=0 AND synchronization_state_desc='SYNCHRONIZED'") == "1",
          "Synchronized availability group")
    sql(a, "ALTER AVAILABILITY GROUP dr_ag SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=1)")
    print("Verified two synchronous SQL Server replicas")


def switch_ag(a, b, listener, pipe):
    identity = f"""SELECT d.group_database_id, r.database_guid, r.family_guid, r.recovery_fork_guid FROM sys.databases d
        JOIN sys.database_recovery_status r ON d.database_id=r.database_id WHERE d.name = N'{pipe.name}'"""
    initial = sql(a, identity).split()
    stored = pipe.query("SELECT source_identity FROM data_replicator_distributor.streams", pipe.name)
    ui.check(initial[0].lower() == stored.lower(), "Capture did not bind to the AG database identity")
    pipe.write_ledger()
    pipe.verify_ledger("handoff")
    ui.check(sql(a, "SELECT COUNT(*) FROM sys.dm_hadr_database_replica_states "
                 "WHERE is_local=0 AND synchronization_state_desc='SYNCHRONIZED'") == "1", "Lost synchronization")
    start = time.monotonic()
    # CLUSTER_TYPE=NONE manual promotion, exclusively on the throwaway pair.
    sql(a, "ALTER AVAILABILITY GROUP dr_ag OFFLINE")
    sql(b, "ALTER AVAILABILITY GROUP dr_ag FORCE_FAILOVER_ALLOW_DATA_LOSS")
    sql(b, "ALTER AVAILABILITY GROUP dr_ag SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=0)")
    ready(lambda: sql(b, f"SELECT sys.fn_hadr_is_primary_replica(N'{pipe.name}')") == "1", "New primary")
    ready(lambda: sql(b, f"SELECT state_desc FROM sys.databases WHERE name=N'{pipe.name}'") == "ONLINE", "Recovery")
    promoted = sql(b, identity).split()
    ui.check(initial[0] == promoted[0] and initial[2:] == promoted[2:], "AG identity or recovery history changed")
    print("Matched AG identity, database family and recovery fork after promotion")
    sql(a, "ALTER AVAILABILITY GROUP dr_ag SET (ROLE=SECONDARY)")
    sql(b, f"ALTER DATABASE [{pipe.name}] SET HADR RESUME")
    # The former primary can remain suspended after a manual promotion.
    # Resume the local secondary and require hardened log progress on both
    # replicas before generating the next transaction for CDC.
    sql(a, f"ALTER DATABASE [{pipe.name}] SET HADR RESUME")
    def synchronized():
        return sql(b, "SELECT COUNT(*) FROM sys.dm_hadr_database_replica_states "
                   "WHERE synchronization_state_desc='SYNCHRONIZED' AND is_suspended=0") == "2"
    try:
        ui.wait_for(synchronized, "Former primary did not rejoin", timeout=35)
    except TimeoutError:
        for host in (a, b):
            print(sql(host, "SELECT is_local, is_suspended, suspend_reason_desc, "
                      "synchronization_state_desc, last_hardened_lsn FROM sys.dm_hadr_database_replica_states"))
        raise
    sql(b, "ALTER AVAILABILITY GROUP dr_ag SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=1)")
    sql(b, "EXEC sys.sp_cdc_add_job @job_type=N'capture', @start_job=1, @continuous=1, @pollinginterval=1", pipe.name)
    pipe.sql_container = b
    listener.move(b)
    print("Promoted SQL Server secondary and started its CDC job")
    return start


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("database", choices=["sqlserver-ag", "postgres"])
    ag = parser.parse_args().database == "sqlserver-ag"
    with contextlib.ExitStack() as cleanup:
        lab = Lab(cleanup.enter_context(contextlib.ExitStack()))
        a = lab.sql_server("sqla")
        b = lab.sql_server("sqlb") if ag else None
        source = Listener(cleanup, a, 1433)
        target = Listener(cleanup, lab.pg(), 5432)
        os.environ["DR_TEST_SQLSERVER"] = f"Server=127.0.0.1,{source.port};Database=master;"
        catalog = "lab_" + secrets.token_hex(10)
        lab.query(f"CREATE DATABASE {catalog}")
        connection = (f"Host=127.0.0.1;Port={target.port};Database={catalog};Username=postgres;"
                      f"Password={os.environ['POSTGRES_PASSWORD']};SSL Mode=Disable")
        pipe = Probe(SimpleNamespace(sql_container=a), catalog, connection, lab.query)
        cleanup.enter_context(pipe.provision())
        if ag:
            create_group(a, b, pipe)
        app = ui.Node(Path(cleanup.enter_context(tempfile.TemporaryDirectory())))
        cleanup.callback(app.stop)
        app.start()
        app.configure(connection, secrets.token_hex(16), secrets.token_hex(16))
        pipe.start(app)
        start = switch_ag(a, b, source, pipe) if ag else lab.switch_pg(target, pipe)
        pipe.update("after-promotion")
        try:
            pipe.verify_ledger("after-promotion")
        except TimeoutError:
            print("Worker state:", lab.query("SELECT status FROM data_replicator_control.runtime", catalog))
            print("Source diagnostics:", sql(pipe.sql_container, """
                SELECT DB_NAME(), DATABASEPROPERTYEX(DB_NAME(),'Updateability'), sys.fn_cdc_get_max_lsn();
                SELECT COUNT(*) AS committed FROM dbo.Items WHERE Label=N'after-promotion';
                SELECT COUNT(*) AS captured FROM cdc.dbo_Items_CT WHERE Label=N'after-promotion';
                SELECT is_local, is_suspended, synchronization_state_desc, last_hardened_lsn
                FROM sys.dm_hadr_database_replica_states;
                SELECT TOP 3 scan_phase, error_count, last_commit_time, last_commit_cdc_time FROM sys.dm_cdc_log_scan_sessions;
                SELECT TOP 3 error_number, error_message FROM sys.dm_cdc_errors ORDER BY entry_time DESC;
                SELECT TOP 3 message FROM msdb.dbo.sysjobhistory ORDER BY instance_id DESC;
                """, pipe.name))
            raise
        elapsed = time.monotonic() - start
        ui.wait_for(lambda: lab.query("SELECT encode(applied_lsn,'hex') FROM data_replicator.pipeline_state",
                                     pipe.target) == lab.query("SELECT encode(applied_lsn,'hex') FROM "
                                                              "data_replicator_distributor.consumers", catalog),
                    "Acknowledgement did not recover")
        ui.check(lab.query("SELECT count(*) FROM data_replicator_distributor.markers WHERE kind='snapshot'",
                           catalog) == "1", "Unexpected reinitialization")
        print(f"Verified 128 ledger transactions, rollback exclusion and a post-promotion commit in {elapsed:.2f}s")
        ui.check(elapsed < 60, "Exceeded the 60 second qualification target")


if __name__ == "__main__":
    main()
