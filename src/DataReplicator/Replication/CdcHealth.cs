using System.Collections.Concurrent;
using Microsoft.Data.SqlClient;

namespace DataReplicator.Replication;

public sealed record CdcHealth(DateTime CheckedAtUtc, bool? Enabled, TimeSpan? ScanAge,
    TimeSpan? CaptureLatency, bool HasErrors, string? Issue, bool Unavailable);

public sealed class CdcHealthMonitor(DatabaseConnections connections)
{
    private readonly ConcurrentDictionary<string, CdcHealth> results = new(StringComparer.Ordinal);

    public CdcHealth? Get(string source) => results.GetValueOrDefault(source);

    // The active scheduler owns this loop. SQL Server outages must never block its heartbeat.
    public async Task RunAsync(PipelineCatalog catalog, CancellationToken token)
    {
        var trackers = new ConcurrentDictionary<string, ScanTracker>(StringComparer.Ordinal);
        var limits = new ParallelOptions { MaxDegreeOfParallelism = 8, CancellationToken = token };
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(15));
        try
        {
            do
            {
                var sources = catalog.All.Select(p => p.Source).Distinct(StringComparer.Ordinal);
                await Parallel.ForEachAsync(sources, limits, async (source, cancel) =>
                {
                    var tracker = trackers.GetOrAdd(source, static _ => new ScanTracker());
                    results[source] = await ProbeAsync(source, tracker, cancel);
                });
            } while (await timer.WaitForNextTickAsync(token));
        }
        finally
        {
            // A later term can publish a scheduler view before its first new sweep.
            results.Clear();
        }
    }

    internal async Task<CdcHealth> ProbeAsync(string source, ScanTracker tracker, CancellationToken token)
    {
        bool? enabled = null;
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(8));
        try
        {
            await using var db = connections.Source(source);
            await db.OpenAsync(deadline.Token);
            // Check this separately so a denied DMV cannot mask a disabled database.
            await using var check = new SqlCommand(
                "SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()", db) { CommandTimeout = 5 };
            enabled = await check.ExecuteScalarAsync(deadline.Token) as bool?;
            if (enabled is null) return Failed("Cannot read database CDC configuration.");
            if (!enabled.Value)
                return new(DateTime.UtcNow, false, null, null, false, "CDC is disabled on the source database.", false);

            // Session zero's cumulative errors and last nonzero latency can outlive a recovery indefinitely.
            // Read only the latest scan and numeric error metadata, never arbitrary SQL error text.
            await using var query = new SqlCommand("""
                SELECT clock.source_time, s.session_id, s.start_time, s.end_time, s.empty_scan_count,
                       s.current_lsn, s.log_record_count, s.latency, s.error_count, e.entry_time, e.error_number, s.successful_end
                FROM (VALUES (GETDATE())) AS clock(source_time)
                OUTER APPLY (
                    SELECT TOP (1) session_id, start_time, end_time, empty_scan_count,
                           current_lsn, log_record_count, latency, error_count,
                           MAX(CASE WHEN error_count = 0 THEN end_time END) OVER () AS successful_end
                    FROM sys.dm_cdc_log_scan_sessions WHERE session_id > 0 ORDER BY session_id DESC
                ) AS s
                OUTER APPLY (
                    SELECT TOP (1) entry_time, error_number
                    FROM sys.dm_cdc_errors ORDER BY entry_time DESC
                ) AS e
                """, db) { CommandTimeout = 5 };
            await using var row = await query.ExecuteReaderAsync(deadline.Token);
            if (!await row.ReadAsync(deadline.Token)) return Failed("Cannot read CDC scan status.");
            var scan = new Scan(row[1] as int?, row[2] as DateTime?, row[3] as DateTime?,
                row[4] as int? ?? 0, row[5] as string, row[6] as long? ?? 0);
            return tracker.Observe(DateTime.UtcNow, row.GetDateTime(0), scan, row[7] as int?,
                row[8] as int? ?? 0, row[9] as DateTime?, row[10] as int?, row[11] as DateTime?);
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            return Failed(error switch
            {
                SqlException { Number: 229 or 262 or 297 or 300 } =>
                    "Access to SQL Server CDC monitoring views was denied. Check database state permissions.",
                SqlException sql => $"SQL Server CDC health query returned error {sql.Number}.",
                OperationCanceledException or TimeoutException => "SQL Server CDC health check timed out.",
                _ => "SQL Server CDC health check failed."
            });
        }

        CdcHealth Failed(string message) => new(DateTime.UtcNow, enabled, null, null, false, message, true);
    }

    internal sealed record Scan(int? Id, DateTime? Start, DateTime? End, int EmptyCount, string? Lsn, long Records);

    internal sealed class ScanTracker
    {
        private Scan? previous;
        private DateTime observedProgress;
        private DateTime? successfulThrough;

        public CdcHealth Observe(DateTime now, DateTime sourceTime, Scan scan, int? latency, int errors,
            DateTime? errorTime, int? errorNumber, DateTime? completed)
        {
            // An idle source coalesces consecutive empty scans in one row. Treat a changing
            // counter or a moving log position as progress even when the commit time is old.
            if (previous != scan)
            {
                if (previous is null || scan.Id is null || scan.Id < previous.Id)
                    successfulThrough = completed;
                else if (successfulThrough is null || completed > successfulThrough)
                    successfulThrough = completed;
                observedProgress = now;
                if (scan.EmptyCount == 0 && scan.End is { } end && end < sourceTime)
                    observedProgress -= sourceTime - end;

                if (errors == 0 && previous is not null && scan.Id == previous.Id &&
                    scan.EmptyCount > previous.EmptyCount)
                    successfulThrough = sourceTime;
                previous = scan;
            }

            var failed = errors > 0 || errorTime.HasValue && (successfulThrough is null || errorTime > successfulThrough);
            var issue = failed
                ? errorNumber is { } number && (scan.Start is null || errorTime >= scan.Start)
                    ? $"SQL Server CDC reported error {number}." : "SQL Server CDC reported a scan error."
                : scan.Id is null ? "No CDC log scan has been observed." : null;
            var age = now > observedProgress ? now - observedProgress : TimeSpan.Zero;
            TimeSpan? delay = scan.EmptyCount == 0 && scan.End.HasValue && latency is >= 0 && !failed
                ? TimeSpan.FromSeconds(latency.Value) : null;
            return new(now, true, age, delay, failed, issue, false);
        }
    }
}
