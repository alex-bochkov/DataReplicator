"""Exercise two independent Linux service profiles and a disposable PostgreSQL catalog.

Run after the Release build. In CI pass --postgres-container and --port, using
the temporary server from integration-tests.sh. Add --sql-container to exercise
a distributed pipeline through the same dashboard. For a local disposable server,
set PGPORT, PGUSER, PGPASSWORD and put psql on PATH. No Python packages needed.
"""
import argparse
import contextlib
import http.cookiejar
import os
from pathlib import Path
import re
import resource
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

PROJECT = Path(__file__).resolve().parents[2] / "src" / "DataReplicator"
APP = PROJECT / "bin" / "Release" / "net10.0" / "DataReplicator.dll"


def check(condition, message):
    # Never include response bodies, request data or credentials in CI errors.
    if not condition:
        raise AssertionError(message)


def wait_for(condition, label, timeout=30):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            raise TimeoutError(label)
        time.sleep(0.25)


class PipelineProbe:
    """Use only the SQL Server container provisioned for this CI run."""

    def __init__(self, args, name, distributor, query):
        self.sql_container = args.sql_container
        self.name = name
        self.target = name + "_target"
        self.query = query
        self.distributor = distributor
        self.destination = distributor.replace(f"Database={name};", f"Database={self.target};", 1)
        connection = os.environ["DR_TEST_SQLSERVER"]
        check(connection.startswith("Server=127.0.0.1,") and ";Database=master;" in connection,
              "Expected the CI SQL Server connection to the local disposable container")
        # The application never receives the fixture administrator's connection.
        self.reader = name + "_reader"
        self.password = "Read1!" + uuid.uuid4().hex
        self.source = (f"{connection.split(';', 1)[0]};Database={name};User ID={self.reader};"
                       f"Password={self.password};Encrypt=True;TrustServerCertificate=True")

    def sql(self, statement, master=False):
        # Pass the ephemeral login through the environment, never as a command argument.
        subprocess.run(["docker", "exec", "-i", "-e", "SQLCMDPASSWORD", self.sql_container,
                        "/opt/mssql-tools18/bin/sqlcmd", "-S", "localhost", "-U", "sa", "-C", "-b",
                        "-l", "15", "-t", "90", "-d", "master" if master else self.name],
                       env={**os.environ, "SQLCMDPASSWORD": os.environ["MSSQL_SA_PASSWORD"]},
                       input=statement + "\nGO\n", text=True, check=True, timeout=120)

    @contextlib.contextmanager
    def provision(self):
        self.query(f"CREATE DATABASE {self.target}")
        try:
            self.sql(f"CREATE DATABASE [{self.name}]", master=True)
            try:
                self.sql(f"ALTER DATABASE [{self.name}] SET ALLOW_SNAPSHOT_ISOLATION ON", master=True)
                self.sql("EXEC sys.sp_cdc_enable_db")
                self.sql(f"CREATE LOGIN [{self.reader}] WITH PASSWORD = '{self.password}'", master=True)
                self.sql(f"""
                    CREATE ROLE [data_replicator_cdc_reader];
                    CREATE TABLE dbo.Items (Id int NOT NULL PRIMARY KEY, Label nvarchar(80) NULL);
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Items',
                        @role_name=N'data_replicator_cdc_reader', @supports_net_changes=0;
                    CREATE TABLE dbo.Workload (Id bigint IDENTITY PRIMARY KEY);
                    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'Workload',
                        @role_name=NULL, @supports_net_changes=0;
                    CREATE USER [{self.reader}] FOR LOGIN [{self.reader}];
                    ALTER ROLE [data_replicator_cdc_reader] ADD MEMBER [{self.reader}];
                    GRANT SELECT ON OBJECT::dbo.Items TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::cdc.dbo_Items_CT TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::cdc.change_tables TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::cdc.captured_columns TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::cdc.ddl_history TO [data_replicator_cdc_reader];
                    GRANT SELECT ON OBJECT::cdc.lsn_time_mapping TO [data_replicator_cdc_reader];
                    DENY INSERT, UPDATE, DELETE, CREATE TABLE TO [{self.reader}];
                    DENY ALTER ON SCHEMA::dbo TO [{self.reader}];
                    DENY ALTER ON SCHEMA::cdc TO [{self.reader}];
                    INSERT INTO dbo.Items VALUES (1, N'snapshot');
                """)
                self.sql("""
                    DECLARE @deadline datetime2 = DATEADD(second, 60, SYSDATETIME());
                    WHILE NOT EXISTS (SELECT 1 FROM cdc.dbo_Items_CT WHERE Id=1)
                    BEGIN
                        IF SYSDATETIME() >= @deadline THROW 51001, 'CDC has not captured the fixture data.', 1;
                        WAITFOR DELAY '00:00:00.250';
                    END;
                """)
                yield self
            finally:
                self.sql(f"ALTER DATABASE [{self.name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
                         f"DROP DATABASE [{self.name}]; "
                         f"IF SUSER_ID(N'{self.reader}') IS NOT NULL DROP LOGIN [{self.reader}]", master=True)
        finally:
            self.query(f"DROP DATABASE {self.target} WITH (FORCE)")

    def start(self, node):
        for kind, connection in (("Source", self.source), ("Distributor", self.distributor),
                                 ("Target", self.destination)):
            result = node.post("/Connections", {"operation": "save", "Input.Kind": kind,
                               "Input.Name": kind, "Input.Advanced": connection})
            check(f"Tested and saved {kind}" in result, f"Could not configure {kind} through the dashboard")

        route = dict(Source="Source", Target="Target", Route="new:Distributor")
        discovery = node.request("/Setup?" + urllib.parse.urlencode(route))
        check("dbo_Items" in discovery, "The setup wizard did not discover the CDC capture")
        page = node.post("/Setup", {
            **route, "Name": "CDC smoke", "Tables[0].Capture": "dbo_Items", "Tables[0].Selected": "true",
            "Tables[0].Schema": "public", "Tables[0].Table": "items", "Tables[0].Columns": "Id=id\nLabel=label"
        }, discovery)
        check("Start snapshot" in page and "via Distributor" in page, "Could not create the distributed pipeline")
        link = re.search(r'href="(/Pipeline/[a-f0-9-]+)"', node.request("/"), re.I)
        check(link, "Pipeline link missing from the dashboard")
        review_link = re.search(r'href="(/Schema/[a-f0-9-]+)"', page, re.I)
        check(review_link, "Missing schema review link")
        self.review_url = review_link.group(1)
        self.pipeline_url = link.group(1)
        self.recovery_url = self.pipeline_url.replace("/Pipeline/", "/Recovery/")
        check(self.recovery_url in page, "Missing checkpoint recovery link")
        check("Worker activity" in page and ("Scan age" in page or "Waiting for the first read-only CDC check" in page),
              "Missing pipeline worker and native CDC diagnostics")
        check(self.query("SELECT to_regclass('public.items') IS NULL", self.target) == "t",
              "Saving the pipeline left a target table before snapshot confirmation")
        result = node.post(link.group(1), {"action": "Initialize", "confirmed": "true"}, page)
        check("Action queued" in result, "Snapshot request was rejected")
        # Only the disposable fixture writer generates ordinary activity in a
        # separate, unmapped table. This avoids waiting for idle CDC scans in CI.
        last_write = 0

        def published():
            nonlocal last_write
            if (self.query("SELECT to_regclass('public.items') IS NOT NULL", self.target) == "t"
                    and self.query("SELECT id, label FROM public.items ORDER BY id", self.target) == "1|snapshot"):
                return True
            if time.monotonic() - last_write >= 2:
                self.sql("SET NOCOUNT ON; INSERT INTO dbo.Workload DEFAULT VALUES;")
                last_write = time.monotonic()
            return False

        wait_for(published, "Read-only snapshot did not publish", timeout=120)
        self.sql("IF OBJECT_ID(N'dbo.DataReplicatorMarker', N'U') IS NOT NULL "
                 "THROW 51002, 'Unexpected source marker table.', 1;")
        wait_for(lambda: self.query("SELECT count(*) FROM data_replicator_distributor.markers "
                                    "WHERE kind='snapshot' AND upper_lsn > lower_lsn", self.name) == "1",
                 "The distributor must record one completed snapshot interval")
        wait_for(lambda: "Capture rate control" in node.request(link.group(1) + "?handler=Status"),
                 "Missing distributor capacity forecast after snapshot")
        print("Verified SELECT-only SQL Server discovery, snapshot publication, capacity forecast and distributor marker")

    def verify_recovery(self, node):
        def idle():
            return self.query("SELECT count(*) FROM data_replicator_control.runtime "
                              "WHERE action IS NULL AND NOT dispatched", self.name) == "1"

        wait_for(idle, "Initialization did not finish")
        plan = node.request(self.recovery_url)
        check("Authoritative target" in plan and "Run full validation" in plan and "dbo_Items" in plan,
              "Incomplete checkpoint recovery review")
        check("Action queued" in node.post(self.pipeline_url, {"action": "Pause"}), "Pause request failed")
        wait_for(lambda: idle() and self.query("SELECT paused FROM data_replicator.pipeline_state", self.target) == "t",
                 "Destination did not pause")
        paused = node.request(self.recovery_url)
        check("Resume delivery" in paused, "Expected a reviewed resume plan")
        ticket = re.search(r'name="ticket" value="([^"]+)"', paused)
        check(ticket, "Missing recovery confirmation")
        result = node.post(self.recovery_url, {"ticket": "invalid", "confirmed": "true"}, paused)
        check("Confirmation expired" in result and idle(), "Unreviewed recovery request accepted")
        result = node.post(self.recovery_url, {"ticket": ticket[1], "confirmed": "true"}, paused)
        check("Resume requested" in result, "Reviewed resume request rejected")
        wait_for(lambda: idle() and self.query("SELECT paused FROM data_replicator.pipeline_state", self.target) == "f",
                 "Reviewed resume did not finish")
        result = node.post(self.recovery_url, {"ticket": ticket[1], "confirmed": "true"}, paused)
        check("plan or worker state changed" in result and idle(), "Stale recovery approval accepted")
        print("Verified admin recovery preflight, signed confirmation, resume and stale approval rejection")

    def verify_reconciliation(self, node):
        route = self.pipeline_url.replace("/Pipeline/", "/Reconciliation/")
        check(route in node.request("/Reconciliation"), "No link to pipeline comparison history")
        check("Scheduled checks are off" in node.request(route), "Incremental checks must be opt-in")
        settings = dict(PollSeconds=1, CommandTimeoutSeconds=60, MarkerTimeoutSeconds=90, WindowTransactions=20,
                        WindowRows=5000, WindowMiB=25, RetentionHours=8, DistributorLimitMiB=1000,
                        ReconciliationMinutes=1, ReconciliationRows=100)
        check("Replication settings saved" in node.post("/Settings", settings), "Cannot enable checks")
        last_write = 0

        def compared():
            nonlocal last_write
            page = node.request(route)
            if "Completed reconciliation pages" in page:
                check("Review differences on" not in page and "public.items" in page,
                      "Unexpected result from scheduled comparison")
                return True
            if time.monotonic() - last_write >= 2:
                self.sql("SET NOCOUNT ON; INSERT INTO dbo.Workload DEFAULT VALUES;")
                last_write = time.monotonic()
            return False

        wait_for(compared, "No completed scheduled comparison", timeout=120)
        settings["ReconciliationMinutes"] = 0
        check("Replication settings saved" in node.post("/Settings", settings), "Cannot disable checks")
        check("Completed reconciliation pages" in node.request(route), "Lost history when disabling schedule")
        print("Verified automatic incremental comparison, persistent history and schedule controls")

    def verify_schema_review(self, node):
        check("No blocked schema changes" in node.request(self.review_url), "Unexpected initial schema history")
        # An external schema deployment is simulated by the test fixture administrator.
        self.sql("ALTER TABLE dbo.Items ADD PendingField int NULL;")
        self.sql("UPDATE dbo.Items SET PendingField=1, Label=N'after DDL' WHERE Id=1;")

        def recorded():
            page = node.request(self.review_url)
            return "PendingField" in page and "outside this CDC capture" in page and "First pending DDL LSN" in page

        wait_for(recorded, "The admin dashboard did not show the uncaptured field", timeout=90)
        check(self.query("SELECT label FROM public.items WHERE id=1", self.target) == "recovered",
              "Delivery skipped past an unreviewed schema change")
        check(self.query("SELECT count(*) FROM data_replicator_distributor.schema_reviews "
                         "WHERE ddl_lsn IS NOT NULL AND after_lsn < ddl_lsn", self.name) == "1",
              "Expected a single pending DDL observation with its prior checkpoint")
        wait_for(lambda: "Capture integrity" in node.request("/Alerts"), "Missing immediate schema incident")
        node.request("/health/replication", status=503)
        page = node.request("/Alerts")
        incident = re.search(r'name="id" value="([a-f0-9-]+)"', page, re.I)
        check(incident, "Missing alert actions")
        for operation, minutes, result in (("acknowledge", 0, "Alert acknowledged"),
                                           ("snooze", 15, "Notifications snoozed"),
                                           ("snooze", 0, "Notifications resumed")):
            check(result in node.post("/Alerts", {"operation": operation, "id": incident[1], "minutes": minutes}),
                  "Incident action failed")
        print("Verified immediate schema incident, unhealthy replication, acknowledgement and snooze")
        print("Verified schema review in the dashboard and preserved delivery checkpoint after source DDL")

    def update(self, label):
        self.sql(f"UPDATE dbo.Items SET Label=N'{label}' WHERE Id=1")

    def write_ledger(self):
        # More source commits than one capture or apply window. A final row
        # comparison alone could hide a missed intermediate transaction.
        self.sql("""
            SET NOCOUNT ON;
            SET XACT_ABORT ON;
            DECLARE @i int=2;
            WHILE @i <= 129
            BEGIN
                BEGIN TRANSACTION;
                INSERT INTO dbo.Items VALUES (@i, CONCAT(N'commit-', @i));
                UPDATE dbo.Items SET Label=CONCAT(N'written-', @i) WHERE Id=1;
                COMMIT;
                SET @i += 1;
            END;
            BEGIN TRANSACTION;
            INSERT INTO dbo.Items VALUES (130, N'rolled back');
            ROLLBACK;
            UPDATE dbo.Items SET Label=N'handoff' WHERE Id=1;
        """)

    def verify_ledger(self, label):
        def complete():
            actual = self.query("SELECT id, label FROM public.items ORDER BY id", self.target).splitlines()
            expected = [f"1|{label}"] + [f"{i}|commit-{i}" for i in range(2, 130)]
            return actual == expected

        wait_for(complete, f"Ledger missing, duplicated or out of order at {label}", timeout=120)

    def verify(self, label):
        def applied():
            return self.query("SELECT id, label FROM public.items ORDER BY id", self.target) == f"1|{label}"
        wait_for(applied, f"Expected one matching target row after {label}", timeout=120)


@contextlib.contextmanager
def database():
    parser = argparse.ArgumentParser()
    parser.add_argument("--postgres-container")
    parser.add_argument("--sql-container")
    parser.add_argument("--port", type=int, default=os.getenv("PGPORT", "5432"))
    args = parser.parse_args()
    if args.sql_container and not args.postgres_container:
        parser.error("--sql-container requires --postgres-container")
    if args.postgres_container:
        client = ["docker", "exec", args.postgres_container, "psql"]
        user, password = "postgres", os.environ["POSTGRES_PASSWORD"]
    else:
        client = ["psql", "-h", "127.0.0.1", "-p", str(args.port)]
        user, password = os.environ["PGUSER"], os.environ["PGPASSWORD"]

    def execute(sql, database_name="postgres"):
        return subprocess.run([*client, "-X", "-Atq", "-U", user, "-d", database_name,
                               "-v", "ON_ERROR_STOP=1", "-c", sql], check=True, timeout=30,
                              text=True, stdout=subprocess.PIPE).stdout.strip()

    name = "ui_" + uuid.uuid4().hex
    execute(f"CREATE DATABASE {name}")
    try:
        def quote(value):
            return '"' + value.replace('"', '""') + '"'

        connection = (f"Host=127.0.0.1;Port={args.port};Database={name};"
                      f"Username={quote(user)};Password={quote(password)};SSL Mode=Disable")
        if args.sql_container:
            with PipelineProbe(args, name, connection, execute).provision() as pipeline:
                yield connection, pipeline
        else:
            yield connection, None
    finally:
        execute(f"DROP DATABASE {name} WITH (FORCE)")


class Node:
    def __init__(self, profile):
        self.profile = profile
        self.proc = None

    def start(self, missing_keys=False):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        self.http = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()), urllib.request.ProxyHandler({}))
        env = {key: value for key, value in os.environ.items()
               if key in ("PATH", "LANG", "LD_LIBRARY_PATH") or key.startswith("DOTNET_")}
        env.update(HOME=str(self.profile), XDG_DATA_HOME=str(self.profile))
        log = self.profile / "service.log"
        with log.open("w") as output:
            self.proc = subprocess.Popen(["dotnet", str(APP), "--urls", self.url], cwd=PROJECT,
                                         env=env, stdout=output, stderr=subprocess.STDOUT)
        if missing_keys:
            check(self.proc.wait(timeout=20) != 0 and "CryptographicException" in log.read_text(),
                  "A missing key ring must prevent startup with the existing node binding")
            return

        def live():
            check(self.proc.poll() is None, "Service stopped during startup")
            try:
                self.request("/health/live")
                return True
            except urllib.error.URLError:
                return False

        wait_for(live, "Service did not start")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
                raise

    def request(self, path, fields=None, status=200):
        body = urllib.parse.urlencode(fields).encode() if fields is not None else None
        try:
            response = self.http.open(self.url + path, body, timeout=20)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            check(response.status == status, f"{path} returned {response.status}, expected {status}")
            return response.read().decode()

    def post(self, path, fields, page=None):
        page = page or self.request(path)
        token = re.search(r'name="__RequestVerificationToken"[^>]*value="([^"]+)"', page)
        check(token, f"{path} has no request verification token")
        return self.request(path, {**fields, "__RequestVerificationToken": token.group(1)})

    def configure(self, connection, admin, operator=None):
        self.request("/health/ready", status=503)
        page = self.request("/")
        check("Configure this node" in page, "Missing first-run wizard")
        response = self.post("/Bootstrap", {
            "Port": 5432, "Advanced": connection, "Join": str(operator is None), "AdminPassword": admin,
            "ConfirmPassword": admin, "OperatorPassword": operator or ""
        }, page)
        check("Sign in" in response, "Node configuration failed")
        check("Replication pipelines" in self.post("/Login", {"Password": admin}, response),
              "Administrator sign-in failed")
        self.request("/Bootstrap", status=404)
        wait_for(self.ready, "Control catalog did not become ready")

    def ready(self):
        # The first refresh after restart must read the shared catalog.
        try:
            with self.http.open(self.url + "/health/ready", timeout=5) as response:
                return response.status == 200
        except urllib.error.HTTPError as error:
            if error.code != 503:
                raise
            return False


def verify_configuration(node, connection):
    node.request("/health/replication")
    node.request("/Connections", {}, status=400)
    alias = {"Input.Kind": "Distributor", "Input.Name": "Hub"}

    def submit(operation, **fields):
        response = node.post("/Connections", {**alias, "operation": operation, **fields})
        check(connection not in response and "Password=" not in response, "Connection details were echoed")
        return response

    secret = {"Input.Advanced": connection}
    check("Connected to " in submit("test", **secret), "Connection test failed")
    check("Tested and saved Hub" in submit("save", **secret), "Connection save failed")
    check("using Hub" in submit("test-saved"), "Saved connection test failed")
    check("Keep the same server" in node.request("/Connections?kind=Distributor&edit=Hub"), "Missing edit form")
    check("Tested and saved Hub" in submit("save", replace="true", **secret), "Credential replacement failed")
    check("Confirm removal" in submit("remove"), "Removal requires confirmation")
    check("using Hub" in submit("test-saved"), "Unconfirmed deletion changed the endpoint")
    check("Removed Hub" in submit("remove", confirmed="true"), "Confirmed removal failed")

    settings = dict(PollSeconds=1, CommandTimeoutSeconds=60, MarkerTimeoutSeconds=90, WindowTransactions=20,
                    WindowRows=5000, WindowMiB=25, RetentionHours=8, DistributorLimitMiB=1000)
    check("validation-summary-errors" in node.post("/Settings", {**settings, "WindowRows": 1}),
          "Invalid window size accepted")
    check("Replication settings saved" in node.post("/Settings", settings), "Valid settings rejected")
    check("Manage connections" in node.request("/Setup"), "Pipeline setup unavailable")
    print("Verified browser configuration, credential replacement, removal and settings validation")

    wait_for(lambda: "No active alerts" in node.request("/Alerts?handler=Status"),
             "The incident store did not initialize")
    node.request("/Alerts", {}, status=400)
    policy_page = node.request("/AlertPolicies")
    policy = {re.search(r'name="(Policy[^"]+)"', tag)[1]: re.search(r'value="([0-9]+)"', tag)[1]
              for tag in re.findall(r'<input[^>]+name="Policy[^>]+>', policy_page)}
    check(len(policy) == 35, "Missing policy fields")
    check("validation-summary-errors" in node.post("/AlertPolicies", {**policy, "Policy.TimeToCapacity.Warning": 1}),
          "Inverted time-to-capacity policy accepted")
    check("validation-summary-errors" in node.post("/AlertPolicies", {**policy, "Policy.Retention.Warning": 1}),
          "Inverted retention policy accepted")
    policy.update({"Policy.SustainSeconds": 1, "Policy.RecoverySeconds": 2, "Policy.TargetLag.Warning": 59,
                   "Policy.Application.Warning": 12, "Policy.Application.Critical": 20})
    check("Alert policies saved" in node.post("/AlertPolicies", policy), "Valid policy rejected")
    print("Verified shared alert configuration, threshold validation and incident history")

    # This site has no pipelines yet. Save settings without invoking either test-send button.
    node.request("/Notifications", {}, status=400)
    password, endpoint_key, bearer = uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4().hex
    fields = {"Input.EmailEnabled": "true", "Input.SmtpHost": "smtp.invalid", "Input.SmtpPort": 587,
              "Input.SmtpUser": "sender", "Input.EmailFrom": "from@example.invalid",
              "Input.EmailTo": "to@example.invalid", "Input.WebhookEnabled": "true"}
    secrets = {"Input.SmtpPassword": password, "Input.WebhookToken": bearer,
               "Input.WebhookUrl": "https://receiver.invalid/" + endpoint_key}

    def notifications(data):
        page = node.post("/Notifications", data)
        check(all(secret not in page for secret in (password, endpoint_key, bearer)), "Notification secret echoed")
        return page

    check("validation-summary-errors" in notifications({**fields, **secrets, "Input.SmtpPort": 0}),
          "Accepted invalid SMTP port")
    check("Notification settings saved" in notifications({**fields, **secrets}), "Could not save notifications")
    check("Notification settings saved" in notifications(fields), "Blank fields did not retain credentials")
    check("validation-summary-errors" in notifications({**fields, "Input.SmtpHost": "new.invalid"}),
          "Credentials followed changed SMTP host")
    cleared = notifications({"Input.EmailEnabled": "false", "Input.WebhookEnabled": "false"})
    check("Notification settings saved" in cleared and "Send test" not in cleared, "Channels stayed enabled")
    check("validation-summary-errors" in notifications(fields), "Disabled channels retained credentials")
    print("Verified notification setup, secret handling and channel removal")


def verify_failover(first, second, pipeline):
    def state(node):
        return node.request("/Cluster?handler=Status")

    wait_for(lambda: "2 of 2" in state(second) and "2 of 2" in state(first), "Both nodes must report heartbeats")
    check('value="5000"' in second.request("/Settings"), "The standby did not inherit the shared settings")
    check('value="59"' in second.request("/AlertPolicies"), "Standby did not load alert thresholds")
    check("Active" in state(first) and "Not active" in state(second), "Unexpected initial leadership")
    local = re.search(r"This node.*?<code>([0-9a-f-]+)</code>", state(first), re.S)
    check(local, "Missing local node identity")
    node = {"id": local.group(1), "confirmed": "true"}
    check("participation disabled" in second.post("/Cluster", {**node, "enabled": "false"}),
          "Could not disable the active node")
    wait_for(lambda: "Active" in state(second) and "Not active" in state(first), "Standby did not take over")
    check("participation enabled" in second.post("/Cluster", {**node, "enabled": "true"}),
          "Could not restore worker participation")
    if pipeline:
        pipeline.update("standby")
        pipeline.verify("standby")
        pipeline.write_ledger()
    # Terminate only the disposable leader. No graceful release of its worker session.
    retiring = re.search(r"This node.*?<code>([0-9a-f-]+)</code>", state(second), re.S)[1]
    second.proc.kill()
    second.proc.wait(timeout=10)
    wait_for(lambda: "Active" in state(first), "The survivor did not take over after abrupt worker loss")
    if pipeline:
        pipeline.verify_ledger("handoff")
        pipeline.update("recovered")
        pipeline.verify_ledger("recovered")
        print("Verified 128 committed ledger rows, excluded a rollback, and verified delivery after leader termination")
    rule = "Service heartbeat " + retiring.replace("-", "")
    wait_for(lambda: rule in first.request("/Alerts?handler=Status").split("Recovery history")[0],
             "Missing service incident after abrupt leader loss", timeout=40)
    first.request("/health/replication", status=503)
    check("participation disabled" in first.post("/Cluster", {"id": retiring, "confirmed": "true", "enabled": "false"}),
          "Could not retire failed test node")
    wait_for(lambda: rule in first.request("/Alerts?handler=Status").split("Recovery history")[-1],
             "Disabled test node did not move to incident history")
    check(first.request("/Alerts").count(rule) == 1, "Failover duplicated a service incident")
    print("Verified shared settings, two heartbeats, planned failover, service alert and confirmed recovery")


def verify_access(first, admin, operator, connection, pipeline):
    login = first.post("/Login?handler=SignOut", {}, first.request("/"))
    check("Replication pipelines" in first.post("/Login", {"Password": operator}, login), "Operator sign-in failed")
    if pipeline:
        first.request(pipeline.review_url, status=403)
        first.request(pipeline.recovery_url, status=403)
        route = pipeline.pipeline_url.replace("/Pipeline/", "/Reconciliation/")
        check("Completed reconciliation pages" in first.request(route), "Operator cannot review comparison history")
    check("Replication alerts" in first.request("/Alerts"), "Operator cannot access incidents")
    for page in ("/Connections", "/Settings", "/Cluster", "/Setup", "/Notifications", "/AlertPolicies"):
        first.request(page, status=403)
    first.stop()
    first.start()
    wait_for(first.ready, "Node failed to restore catalog access")
    check("Replication pipelines" in first.post("/Login", {"Password": admin}), "Restart login failed")
    check('value="5000"' in first.request("/Settings"), "Settings did not survive restart")
    recovery = "/Bootstrap?recover=true"
    check("Reconnect this node" in first.request(recovery), "Missing local reconnect form")
    result = first.post(recovery, {"Recover": "true", "Advanced": connection, "AdminPassword": admin,
                                  "ConfirmPassword": admin, "Port": 5432})
    check("Sign in" in result, "Control database reconnection failed")
    first.stop()
    keys = first.profile / "DataReplicator" / "keys"
    keys.rename(keys.with_name("unavailable"))
    first.start(missing_keys=True)
    print("Verified operator permissions, restart, control reconnection and fail-closed key loss")


def main():
    check(APP.is_file(), "Build DataReplicator in Release mode first")
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    admin, operator = uuid.uuid4().hex, uuid.uuid4().hex
    with database() as (connection, pipeline), contextlib.ExitStack() as stack:
        def start_node():
            node = Node(Path(stack.enter_context(tempfile.TemporaryDirectory())))
            stack.callback(node.stop)
            node.start()
            return node

        first = start_node()
        first.configure(connection, admin, operator)
        verify_configuration(first, connection)
        wait_for(lambda: "Active" in first.request("/Cluster"), "First node did not become active")
        if pipeline:
            pipeline.start(first)
            pipeline.verify_recovery(first)
            pipeline.verify_reconciliation(first)
        second = start_node()
        second.configure(connection, admin)
        verify_failover(first, second, pipeline)
        if pipeline:
            pipeline.verify_schema_review(first)
        verify_access(first, admin, operator, connection, pipeline)


if __name__ == "__main__":
    main()
