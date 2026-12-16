"""Exercise the actual Release service against fresh dashboard-smoke fixtures."""
import json
import os
from pathlib import Path
import random
import resource
import runpy
import tempfile
import time
import uuid

# Share setup, read-only login grants, HTTP client and cleanup with the UI test.
smoke = runpy.run_path(str(Path(__file__).with_name("dashboard-smoke.py")))
check, wait_for = smoke["check"], smoke["wait_for"]
REPORT = Path("TestResults/qualification.json")
SCHEMA = "data_replicator_distributor"


def settings():
    def get(name, default, low=0, high=1_000_000_000):
        key = "DR_QUALIFY_" + name
        value = int(os.getenv(key, str(default)))
        check(low <= value <= high, f"{key} must be between {low} and {high}")
        return value

    return dict(seed=get("SEED", 104729), batch=get("BATCH", 128, 1, 5000),
                kills=get("KILLS", 2, 1, 10000), seconds=get("SECONDS", 0, high=2592000),
                changes=get("CHANGES", 0), outage_seconds=get("OUTAGE_SECONDS", 5, high=604800),
                timeout=get("TIMEOUT", 180, 60, 86400), min_tps=get("MIN_TPS", 0),
                max_p95_ms=get("MAX_P95_MS", 0), min_catchup_x=get("MIN_CATCHUP_X", 0),
                max_restart_seconds=get("MAX_RESTART_SECONDS", 0))


def save(result):
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


# The mapped table must not have triggers. Instrument the test database's
# checkpoint table instead. Each source commit advances row 1 AND inserts
# two immutable ledger entries. Record whether all share the checkpoint's
# physical transaction (xmin). Ignore CDC watermarks, which do not touch row 1.
AUDIT = """
    CREATE TABLE fault (seq integer PRIMARY KEY);
    CREATE TABLE audit (
        observed bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, seq integer NOT NULL,
        lsn bytea NOT NULL, same_tx boolean NOT NULL, latency_ms bigint NOT NULL
    );
    CREATE INDEX audit_seq ON audit(seq);
    CREATE FUNCTION observe_commit() RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE stamp text; n integer;
    BEGIN
        SELECT label INTO stamp FROM items WHERE id=1 AND xmin=NEW.xmin;
        IF NOT FOUND THEN RETURN NEW; END IF;
        n := split_part(stamp, ':', 1)::integer;
        INSERT INTO audit(seq,lsn,same_tx,latency_ms)
        SELECT n, NEW.applied_lsn,
               (SELECT count(*)=2 FROM items WHERE id IN (2*n,2*n+1) AND xmin=NEW.xmin)
                   AND NOT EXISTS (SELECT 1 FROM items WHERE id=-1),
               floor(extract(epoch FROM clock_timestamp())*1000)::bigint - split_part(stamp, ':', 2)::bigint;
        IF EXISTS (SELECT FROM fault WHERE seq=n) THEN PERFORM pg_sleep(300); END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER observe AFTER UPDATE OF applied_lsn ON data_replicator.pipeline_state
        FOR EACH ROW WHEN (OLD.applied_lsn IS DISTINCT FROM NEW.applied_lsn)
        EXECUTE FUNCTION observe_commit();
"""


class Trial:
    def __init__(self, node, pipeline, result):
        self.node = node
        self.db = pipeline
        self.result = result
        self.config = result["settings"]
        self.batch = self.config["batch"]
        self.random = random.Random(self.config["seed"])
        self.last = 0
        self.target(AUDIT)

    def target(self, sql):
        return self.db.query(sql, self.db.target)

    def queue(self, sql):
        return self.db.query(sql, self.db.name)

    def write(self, count):
        # Five logical mutations per commit: two durable inserts, one
        # transient insert/delete and the timestamped update. The rollback
        # sentinel must never be delivered. Only this fixture can write SQL.
        end = self.last + count
        check(end <= 1_073_741_823, "Ledger exceeded the fixture's int key range")
        self.db.sql(f"""
            SET NOCOUNT ON;
            SET XACT_ABORT ON;
            DECLARE @i int={self.last + 1};
            WHILE @i <= {end}
            BEGIN
                BEGIN TRANSACTION;
                INSERT dbo.Items VALUES (2*@i, CONCAT(N'left-', @i)), (2*@i+1, CONCAT(N'right-', @i));
                INSERT dbo.Items VALUES (-1, N'temporary');
                DELETE dbo.Items WHERE Id=-1;
                UPDATE dbo.Items SET Label=CONCAT(@i, N':', DATEDIFF_BIG(millisecond, '19700101', SYSUTCDATETIME()))
                    WHERE Id=1;
                COMMIT;
                SET @i+=1;
            END;
            BEGIN TRANSACTION;
            INSERT INTO dbo.Items VALUES (-2, N'never committed');
            ROLLBACK;
            IF (SELECT MAX(Id) FROM dbo.Items) <> {2*end+1}
                THROW 51003, 'Writer did not commit the requested ledger.', 1;
        """)
        self.last = end

    def await_delivery(self, first=None):
        observed = None

        def applied():
            nonlocal observed
            check(self.node.proc.poll() is None, "Service exited during workload")
            if first is None:
                return self.target(f"SELECT EXISTS(SELECT FROM audit WHERE seq={self.last})") == "t"
            status = self.target(f"SELECT CASE WHEN EXISTS(SELECT FROM audit WHERE seq={self.last}) THEN 2 "
                                 f"WHEN EXISTS(SELECT FROM audit WHERE seq={first}) THEN 1 ELSE 0 END")
            if status in ("1", "2") and observed is None:
                observed = time.monotonic()
            return status == "2"

        wait_for(applied, f"Target did not commit ledger sequence {self.last}", self.config["timeout"])
        return observed

    def baseline(self):
        started = time.monotonic()
        while True:
            self.write(self.batch)
            self.await_delivery()
            elapsed = time.monotonic() - started
            self.result["normal"] = dict(transactions=self.last, mutations=5*self.last,
                                         seconds=elapsed, tps=self.last/elapsed)
            save(self.result)
            if elapsed >= self.config["seconds"] and self.last*5 >= self.config["changes"]:
                break
        latencies = self.target("""
            SELECT min(latency_ms), percentile_disc(0.50) WITHIN GROUP (ORDER BY latency_ms),
                   percentile_disc(0.95) WITHIN GROUP (ORDER BY latency_ms),
                   percentile_disc(0.99) WITHIN GROUP (ORDER BY latency_ms), max(latency_ms) FROM audit
        """)
        values = list(map(int, latencies.split("|")))
        check(values[0] >= 0, "Negative latency, verify fixture clocks")
        self.result["normal"]["latency_ms"] = dict(zip(("min", "p50", "p95", "p99", "max"), values))

    def outage(self):
        # Disable new connections and disconnect existing clients in this
        # disposable target only. Keep the distributor and publisher online.
        initial = self.last
        captured = int(self.queue(f"SELECT captured_sequence FROM {SCHEMA}.streams"))
        self.db.query(f"ALTER DATABASE {self.db.target} ALLOW_CONNECTIONS false")
        try:
            self.db.query(f"SELECT pg_terminate_backend(pid,10000) FROM pg_stat_activity "
                          f"WHERE datname='{self.db.target}'")
            check(self.db.query(f"SELECT count(*) FROM pg_stat_activity WHERE datname='{self.db.target}'") == "0",
                  "Target connections remained open")
            started = time.monotonic()
            # Pace the outage workload to the observed normal throughput.
            while True:
                self.write(self.batch)
                remaining = self.config["outage_seconds"] - (time.monotonic() - started)
                if remaining <= 0:
                    break
                time.sleep(min(remaining, self.batch/self.result["normal"]["tps"]))
            queued = self.last - initial

            def backlog():
                # Format v1 metadata-only watermarks are 26 bytes. Exclude
                # them so an idle capture cannot satisfy the backlog check.
                return int(self.queue(f"SELECT count(*) FROM {SCHEMA}.transactions "
                                      f"WHERE sequence_number>{captured} AND payload_bytes>26")) == queued

            wait_for(backlog, "The distributor did not durably capture every outage transaction",
                     self.config["timeout"])
            seconds = time.monotonic() - started
        finally:
            self.db.query(f"ALTER DATABASE {self.db.target} ALLOW_CONNECTIONS true")
        start = time.monotonic()
        first_seen = self.await_delivery(first=initial+1)
        elapsed = time.monotonic() - start
        # Both gates and total throughput still include reconnect and all polling.
        self.result["outage"] = dict(seconds=seconds, queued_transactions=queued, drain_seconds=elapsed,
                                     first_commit_seconds=first_seen-start,
                                     remaining_drain_seconds=elapsed-(first_seen-start),
                                     tps=queued/elapsed, catchup_x=queued/elapsed/self.result["normal"]["tps"])

    def crash(self):
        # Randomize the precise source transaction, then kill the service
        # when data and checkpoint have been written but not committed.
        chosen = self.last + self.random.randint(1, self.batch)
        self.target(f"INSERT INTO fault VALUES ({chosen})")
        self.write(self.batch)
        blocked = (f"FROM pg_stat_activity WHERE datname='{self.db.target}' "
                   "AND application_name='DataReplicator' AND wait_event='PgSleep'")
        wait_for(lambda: self.db.query("SELECT count(*) " + blocked) == "1",
                 f"Did not reach the in-flight checkpoint at {chosen}", self.config["timeout"])
        check(self.target(f"SELECT max(seq)={chosen-1} AND (SELECT max(id) FROM items)={2*chosen-1} FROM audit") == "t",
              "Uncommitted changes or a partial transaction became visible")
        start = time.monotonic()
        self.node.proc.kill()
        self.node.proc.wait(timeout=10)
        # PostgreSQL may keep sleeping even after loss of the client socket.
        # Terminate just the test backend, forcing rollback before restart.
        self.db.query("SELECT pg_terminate_backend(pid,10000) " + blocked)
        self.target("DELETE FROM fault")
        check(self.target(f"SELECT count(*) FROM items WHERE id>={2*chosen}") == "0",
              "Interrupted target transaction did not roll back")
        self.node.start()
        wait_for(self.node.ready, "Service did not recover its catalog after SIGKILL")
        self.await_delivery()
        self.result["restarts"].append(dict(interrupted_seq=chosen, recovery_seconds=time.monotonic()-start))

    def verify(self):
        # Match every commit and row, not just the final watermark. Identity
        # gaps after aborted commits are legal, sequence gaps are not.
        ledger = self.target("""
            SELECT count(*), count(*) FILTER (WHERE seq<>expected OR NOT same_tx OR prior>=lsn)
            FROM (SELECT *, row_number() OVER (ORDER BY observed) AS expected,
                         lag(lsn) OVER (ORDER BY observed) AS prior FROM audit) AS events
        """)
        check(ledger == f"{self.last}|0", f"Commit count or ordering/atomicity check failed ({ledger})")
        rows = self.target(f"""
            SELECT count(*), count(*) FILTER (WHERE id<1 OR id>{2*self.last+1} OR
                CASE WHEN id=1 THEN split_part(label,':',1) IS DISTINCT FROM '{self.last}'
                     ELSE label IS DISTINCT FROM (CASE WHEN id%2=0 THEN 'left-' ELSE 'right-' END || (id/2)::text)
                END) FROM items
        """)
        check(rows == f"{2*self.last+1}|0", f"Ledger data or rollback check failed ({rows})")
        final = self.target("SELECT encode(lsn,'hex') FROM audit ORDER BY observed DESC LIMIT 1")
        wait_for(lambda: self.queue(f"SELECT applied_lsn>=decode('{final}','hex') FROM {SCHEMA}.consumers") == "t",
                 "Distributor acknowledgement did not reach the final target transaction")
        self.result["integrity"] = dict(transactions=self.last, mutations=5*self.last, rows=2*self.last+1,
                                        failed_checks=0)

    def phase(self, name, action):
        print(f"Qualification - {name}", flush=True)
        self.result["phase"] = name
        save(self.result)
        action()
        save(self.result)


def gates(result):
    cfg = result["settings"]
    check(result["normal"]["tps"] >= cfg["min_tps"], "Normal throughput below threshold")
    check(result["outage"]["catchup_x"] >= cfg["min_catchup_x"], "Catch-up ratio below threshold")
    if cfg["max_p95_ms"]:
        check(result["normal"]["latency_ms"]["p95"] <= cfg["max_p95_ms"], "P95 latency above threshold")
    if cfg["max_restart_seconds"]:
        check(max(r["recovery_seconds"] for r in result["restarts"]) <= cfg["max_restart_seconds"],
              "Restart recovery above threshold")


def main():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    result = dict(status="incomplete", phase="setup", revision=os.getenv("GITHUB_SHA"),
                  settings=settings(), restarts=[])
    save(result)
    with smoke["database"]() as (connection, pipeline), tempfile.TemporaryDirectory() as home:
        check(pipeline is not None, "Qualification requires the disposable SQL and PostgreSQL containers")
        node = smoke["Node"](Path(home))
        try:
            node.start()
            node.configure(connection, uuid.uuid4().hex, uuid.uuid4().hex)
            pipeline.start(node)
            trial = Trial(node, pipeline, result)
            trial.phase("normal", trial.baseline)
            trial.phase("outage", trial.outage)
            for index in range(result["settings"]["kills"]):
                trial.phase(f"restart {index+1}", trial.crash)
            trial.phase("integrity", trial.verify)
            trial.phase("thresholds", lambda: gates(result))
        finally:
            node.stop()
    result.update(status="passed", phase="complete")
    save(result)
    print(f"Qualification passed. {result['integrity']}, normal {result['normal']}, outage {result['outage']}")


if __name__ == "__main__":
    main()
