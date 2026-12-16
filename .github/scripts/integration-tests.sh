#!/usr/bin/env bash
set -euo pipefail

# Test-only credentials and ports belong to this run. Never use a configured database.
MSSQL_SA_PASSWORD="Test1!$(openssl rand -hex 20)"
POSTGRES_PASSWORD="Test2!$(openssl rand -hex 20)"
export MSSQL_SA_PASSWORD POSTGRES_PASSWORD
echo "::add-mask::$MSSQL_SA_PASSWORD"
echo "::add-mask::$POSTGRES_PASSWORD"

sql=''
pg=''
cleanup() {
  if [[ -n "$sql" ]]; then docker rm -f "$sql" >/dev/null || true; fi
  if [[ -n "$pg" ]]; then docker rm -f "$pg" >/dev/null || true; fi
}
trap cleanup EXIT

sql=$(docker run -d --rm -p 127.0.0.1::1433 -e ACCEPT_EULA=Y -e MSSQL_PID=Developer \
  -e MSSQL_AGENT_ENABLED=true -e MSSQL_SA_PASSWORD mcr.microsoft.com/mssql/server:2025-latest)
pg=$(docker run -d --rm -p 127.0.0.1::5432 -e POSTGRES_PASSWORD postgres:17)
sql_address=$(docker port "$sql" 1433/tcp)
pg_address=$(docker port "$pg" 5432/tcp)

# The SQL listener starts before the Agent that executes CDC capture jobs.
ready() {
  docker exec "$pg" pg_isready -q -h 127.0.0.1 -U postgres &&
    docker exec -e SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" "$sql" \
      /opt/mssql-tools18/bin/sqlcmd -U sa -S localhost -C -b -l 3 \
      -Q "IF NOT EXISTS (SELECT 1 FROM msdb.dbo.syssessions) THROW 51000, 'Waiting for SQL Server Agent', 1;"
}
deadline=$((SECONDS+180))
until ready >/dev/null 2>&1; do
  if (( SECONDS >= deadline )); then
    ready || true
    echo 'SQL Server, SQL Server Agent or PostgreSQL startup timed out.' >&2
    exit 1
  fi
  sleep 2
done

export DR_TEST_SQLSERVER="Server=127.0.0.1,${sql_address##*:};Database=master;User ID=sa;Password=$MSSQL_SA_PASSWORD;Encrypt=True;TrustServerCertificate=True"
export DR_TEST_POSTGRES="Host=127.0.0.1;Port=${pg_address##*:};Database=postgres;Username=postgres;Password=$POSTGRES_PASSWORD"
dotnet test DataReplicator.slnx --configuration Release --logger trx --results-directory TestResults

# An unset connection variable would otherwise turn a successful run into a silent skip.
python3 - <<'PY'
import pathlib
import xml.etree.ElementTree as ET

tests = []
for path in pathlib.Path("TestResults").glob("*.trx"):
    report = ET.parse(path)
    ids = {test.attrib["id"] for test in report.iterfind(".//{*}UnitTest")
           if "IntegrationTests" in test.find("{*}TestMethod").attrib["className"]}
    tests.extend(result for result in report.iterfind(".//{*}UnitTestResult")
                 if result.get("testId") in ids)
if not tests or any(test.attrib["outcome"] != "Passed" for test in tests):
    raise SystemExit("Expected the database integration tests to run and pass.")
print(f"Verified {len(tests)} integration test(s).")
PY

python3 .github/scripts/dashboard-smoke.py --postgres-container "$pg" --port "${pg_address##*:}" --sql-container "$sql"

python3 .github/scripts/qualification.py --postgres-container "$pg" --port "${pg_address##*:}" --sql-container "$sql"

python3 .github/scripts/restore-rehearsal.py --postgres-container "$pg" --port "${pg_address##*:}" --sql-container "$sql"
