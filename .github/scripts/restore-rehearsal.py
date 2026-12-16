"""Restore fresh test databases separately and exercise the admin recovery wizard."""
import argparse
import contextlib
import html
import os
from pathlib import Path
import re
import resource
import runpy
import subprocess
import tempfile
import time
import uuid

smoke = runpy.run_path(str(Path(__file__).with_name("dashboard-smoke.py")))
check, wait_for = smoke["check"], smoke["wait_for"]
DISTRIBUTOR = "data_replicator_distributor"
STATE = "data_replicator.pipeline_state"


def fixtures():
    # Check both mapped ports before dashboard-smoke provisions any databases.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-container", required=True)
    parser.add_argument("--sql-container", required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    def port(container, internal):
        check(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", container), "Invalid container name")
        address = subprocess.check_output(["docker", "port", container, f"{internal}/tcp"],
                                          text=True, timeout=10).strip()
        match = re.fullmatch(r"127\.0\.0\.1:([0-9]+)", address)
        check(match, "Expected a disposable loopback port")
        return int(match[1])

    check(port(args.postgres_container, 5432) == args.port, "PostgreSQL fixture port mismatch")
    sql_port = port(args.sql_container, 1433)
    check(os.getenv("DR_TEST_SQLSERVER", "").startswith(f"Server=127.0.0.1,{sql_port};Database=master;"),
          "SQL Server fixture port mismatch")
    return args.postgres_container


@contextlib.contextmanager
def hold_publisher(container, pipeline, pipeline_id):
    # Acquire the same advisory lock as PostgresDistributor.LockAsync. Keep
    # capture from racing ahead of the subscriber's first restore check.
    key = int.from_bytes(uuid.UUID(pipeline_id).bytes_le[:8], byteorder="big", signed=True)
    tag = "restore_" + uuid.uuid4().hex
    command = ["docker", "exec", "-i", container, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
               "-U", "postgres", "-d", pipeline.name]
    with subprocess.Popen(command, text=True, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as guard:
        try:
            guard.stdin.write(f"""
                BEGIN;
                SET LOCAL lock_timeout='5s';
                SET LOCAL idle_in_transaction_session_timeout='120s';
                SELECT pg_advisory_xact_lock({key});
                SET LOCAL application_name='{tag}';
            """)
            guard.stdin.flush()

            def locked():
                check(guard.poll() is None, "Publisher lock session ended unexpectedly")
                return pipeline.query(f"SELECT count(*) FROM pg_stat_activity WHERE application_name='{tag}' "
                                      "AND state='idle in transaction'") == "1"

            wait_for(locked, "Publisher lock was not acquired", 15)
            yield
            check(locked(), "Publisher lock expired during the restore")
        finally:
            try:
                guard.communicate("ROLLBACK;\n", timeout=10)
            except subprocess.TimeoutExpired:
                guard.kill()
                guard.wait(timeout=5)
                raise
        check(guard.returncode == 0, "Publisher lock session failed")


class Rehearsal:
    def __init__(self, pipeline, node, control):
        self.pipeline = pipeline
        self.node = node
        self.control = control
        self.password = uuid.uuid4().hex
        self.queue = pipeline.name
        self.target = pipeline.target

    def destination(self, sql):
        return self.pipeline.query(sql, self.target)

    def distributor(self, sql):
        return self.pipeline.query(sql, self.queue)

    def ack(self):
        return self.distributor(f"SELECT encode(applied_lsn,'hex') FROM {DISTRIBUTOR}.consumers")

    def captured(self):
        return self.distributor(f"SELECT encode(captured_lsn,'hex') FROM {DISTRIBUTOR}.streams")

    def checkpoint(self):
        return self.destination(f"SELECT encode(applied_lsn,'hex') FROM {STATE}")

    def blocked(self):
        return self.destination(f"SELECT reinitialize_reason IS NOT NULL FROM {STATE}") == "t"

    def paused(self):
        return self.destination(f"SELECT paused FROM {STATE}") == "t"

    def ledger(self):
        return self.destination("SELECT id, label FROM public.items ORDER BY id")

    def audits(self):
        return int(self.pipeline.query("SELECT count(*) FROM data_replicator_control.audit "
                                      "WHERE operation LIKE 'Request checkpoint repair on %'", self.control))

    def settled(self):
        wait_for(lambda: self.pipeline.query("SELECT action IS NULL AND NOT dispatched "
                                             "FROM data_replicator_control.runtime", self.control) == "t",
                 "Recovery request did not complete", 45)

    def start(self):
        self.node.start()
        wait_for(self.node.ready, "Control catalog unavailable after restart")
        check("Replication pipelines" in self.node.post("/Login", {"Password": self.password}),
              "Administrator login failed after restart")
        wait_for(lambda: "<strong>Active</strong>" in self.node.request("/Cluster?handler=Status"),
                 "No leader after restart")

    def stop(self):
        self.node.stop()
        wait_for(lambda: self.pipeline.query("SELECT count(*) FROM pg_stat_activity WHERE "
                                             f"datname IN ('{self.target}','{self.queue}')") == "0",
                 "Database clients still connected after service shutdown")

    def restore(self, db, incoming, outgoing):
        check(self.node.proc.poll() is not None, "Stop the service before switching databases")
        self.pipeline.query(f"ALTER DATABASE {db} RENAME TO {db}_{outgoing}")
        try:
            self.pipeline.query(f"ALTER DATABASE {db}_{incoming} RENAME TO {db}")
        except Exception:
            self.pipeline.query(f"ALTER DATABASE {db}_{outgoing} RENAME TO {db}")
            raise

    def submit(self, step, expected, name="CDC smoke"):
        self.settled()

        def attempt():
            form = self.node.request(self.path)
            ticket = re.search(r'name="ticket" value="([^"]+)"', form)
            if f"2. {step}</h2>" not in form or not ticket:
                return False
            response = self.node.post(self.path, {"ticket": html.unescape(ticket[1]),
                                                 "name": name, "confirmed": "true"}, form)
            if expected in response:
                return True
            # A concurrent worker may briefly own the lock. Re-read the
            # wizard to obtain a fresh, state-bound ticket before retrying.
            check(any(text in response for text in ("is busy", "worker state changed",
                                                     "Recovery could not start", "No action was queued")),
                  f"Unexpected recovery response for {step}")
            return False

        wait_for(attempt, f"Wizard did not complete {step}", 45)

    def repair(self, restored):
        self.submit("Pause delivery", "Pause requested")
        wait_for(self.paused, "Pause not applied")
        check(self.checkpoint() == restored, "Pause changed target position")
        rows, previous, audits = self.ledger(), self.ack(), self.audits()
        self.submit("Repair acknowledgement", "Enter the exact pipeline name", name="wrong")
        check(self.ack() == previous and self.audits() == audits, "Incorrect name accepted")
        self.submit("Repair acknowledgement", "Acknowledgement verified")
        check(self.checkpoint() == restored == self.ack() and self.paused() and not self.blocked(),
              "Repair did not pin the paused target position")
        check(self.ledger() == rows and self.audits() > audits, "Repair changed rows or audit entry missing")
        self.submit("Resume delivery", "Resume requested")
        wait_for(lambda: not self.paused() and not self.blocked(), "Resume did not complete")

    def validate(self):
        timestamp = f"SELECT COALESCE(validated_at::text,'none') FROM {STATE}"
        previous = self.destination(timestamp)
        self.submit("Run full validation", "Validate requested")
        last_write = 0

        def completed():
            nonlocal last_write
            if self.destination(timestamp) != previous:
                return True
            if time.monotonic() - last_write >= 2:
                # Only the fixture writer advances activity in an unmapped table.
                self.pipeline.sql("SET NOCOUNT ON; INSERT INTO dbo.Workload DEFAULT VALUES;")
                last_write = time.monotonic()
            return False

        wait_for(completed, "Full validation timed out", 120)
        self.settled()
        page = self.node.request(self.path)
        check(">Match</span>" in page and ">Mismatch</span>" not in page, "Full comparison failed")
        wait_for(lambda: self.ack() == self.checkpoint(), "Validation was not acknowledged")
        check(self.distributor(f"SELECT count(*) FROM {DISTRIBUTOR}.markers WHERE kind='snapshot'") == "1",
              "Recovery unexpectedly reinitialized the target")

    def run(self, controller, container):
        self.node.start()
        self.node.configure(controller, self.password, uuid.uuid4().hex)
        self.pipeline.start(self.node)
        pipeline_id = self.destination(f"SELECT pipeline_id FROM {STATE}")
        self.path = "/Recovery/" + pipeline_id
        self.settled()
        wait_for(lambda: self.ack() == self.checkpoint(), "Initial snapshot not acknowledged")
        self.stop()
        initial, baseline = self.checkpoint(), self.ledger()
        check(initial and initial == self.ack(), "Inconsistent initial backup")
        for db in (self.target, self.queue):
            self.pipeline.query(f"CREATE DATABASE {db}_backup TEMPLATE {db}")

        self.start()
        self.pipeline.write_ledger()
        self.pipeline.verify_ledger("handoff")
        wait_for(lambda: self.ack() == self.checkpoint(), "Ledger not acknowledged")
        self.stop()
        current, expected = self.checkpoint(), self.ledger()
        check(current == self.ack() and current > initial, "Ledger checkpoint did not advance")

        started = time.monotonic()
        self.restore(self.target, "backup", "current")
        self.start()
        wait_for(self.blocked, "Target behind its acknowledgement was not blocked")
        check(self.checkpoint() == initial and self.ack() == current and self.ledger() == baseline,
              "Unverified target restore moved data or checkpoints")
        self.repair(initial)
        self.pipeline.verify_ledger("handoff")
        wait_for(lambda: self.ack() == self.checkpoint() and self.checkpoint() >= current, "Replay incomplete")
        check(self.ledger() == expected, "Target contents differ after replay")
        print(f"Target restore and retained replay completed in {time.monotonic()-started:.2f}s", flush=True)
        self.validate()
        self.stop()

        final = self.checkpoint()
        check(final == self.ack(), "Inconsistent distributor backup")
        self.restore(self.queue, "backup", "current")
        check(self.captured() < final and self.ack() == initial, "Wrong distributor restore point")
        with hold_publisher(container, self.pipeline, pipeline_id):
            self.start()
            wait_for(self.blocked, "Restored distributor behind the destination was not blocked")
            page = self.node.request(self.path)
            check("destination is ahead of capture" in page and 'name="ticket"' not in page,
                  "Wizard offered an unsafe operation with incomplete capture")
        wait_for(lambda: self.captured() >= final, "Capture did not recover after lock release", 60)
        page = self.node.request(self.path)
        check(self.blocked() and self.checkpoint() == final and self.ack() == initial and self.ledger() == expected
              and "2. Recovery blocked" in page and 'name="ticket"' not in page,
              "Recapture alone must not override the unresolved restore mismatch")
        print("Verified fail-closed behavior after an independent distributor restore", flush=True)

        self.stop()
        started = time.monotonic()
        self.restore(self.queue, "current", "recaptured")
        check(self.ack() == final == self.checkpoint(), "Incompatible distributor fallback")
        self.start()
        self.repair(final)
        print(f"Compatible distributor restored in {time.monotonic()-started:.2f}s", flush=True)
        self.pipeline.update("post-disaster")
        self.pipeline.verify_ledger("post-disaster")
        wait_for(lambda: self.ack() == self.checkpoint() and self.checkpoint() > final,
                 "Fresh source write was not acknowledged")
        self.validate()
        print("Verified fresh delivery, both full validations and recovery audit records", flush=True)


def main():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    container = fixtures()
    with smoke["database"]() as (connection, pipeline), tempfile.TemporaryDirectory() as home:
        # The control catalog must survive replacement of the distributor.
        control = pipeline.name + "_control"
        controller = connection.replace(f"Database={pipeline.name};", f"Database={control};", 1)
        check(controller != connection, "Expected a separate control catalog")
        with contextlib.ExitStack() as cleanup:
            pipeline.query(f"CREATE DATABASE {control}")
            for name in (control, pipeline.target + "_backup", pipeline.target + "_current",
                         pipeline.name + "_backup", pipeline.name + "_current", pipeline.name + "_recaptured"):
                cleanup.callback(pipeline.query, f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
            node = smoke["Node"](Path(home))
            cleanup.callback(node.stop)
            Rehearsal(pipeline, node, control).run(controller, container)


if __name__ == "__main__":
    main()
