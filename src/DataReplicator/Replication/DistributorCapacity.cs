using Npgsql;

namespace DataReplicator.Replication;

// The entire PostgreSQL publication rolls back on this error, including any
// commits that would fit. Retry the fitting prefix from the durable checkpoint.
internal sealed class DistributorCapacityException(long required, int fitting) :
    ReplicationException("The distributor needs more payload space. Check stream capacity, retention and subscriber progress.")
{
    public long RequiredBytes { get; } = required;
    public int FittingRecords { get; } = fitting;
}

public sealed record RetentionPins(DateTime CheckedUtc, DateTime? OldestUtc, int Enabled, int Blocked, Guid[] Subscribers)
{
    internal static async Task<RetentionPins> ReadAsync(NpgsqlConnection db, Guid stream, DateTime now, CancellationToken token)
    {
        // Only the first retained record and the enabled consumer set matter.
        // Cap the serialized list for streams with large fan-out.
        await using var query = new NpgsqlCommand("""
            WITH first_record AS (
                SELECT commit_lsn,captured_at FROM data_replicator_distributor.transactions
                WHERE stream_id=@stream ORDER BY commit_lsn LIMIT 1
            ), subscribers AS (
                SELECT consumer_id,applied_lsn, EXISTS (
                    SELECT FROM first_record WHERE applied_lsn IS NULL OR applied_lsn < commit_lsn
                ) AS pinned FROM data_replicator_distributor.consumers WHERE stream_id=@stream AND enabled
            )
            SELECT (SELECT captured_at FROM first_record), count(*)::int, count(*) FILTER (WHERE pinned)::int,
                ARRAY(SELECT consumer_id FROM subscribers WHERE pinned ORDER BY applied_lsn NULLS FIRST, consumer_id LIMIT 10)
            FROM subscribers
            """, db);
        query.Parameters.AddWithValue("stream", stream);
        await using var row = await query.ExecuteReaderAsync(token);
        await row.ReadAsync(token);
        return new(now, row.IsDBNull(0) ? null : row.GetDateTime(0), row.GetInt32(1), row.GetInt32(2),
            row.GetFieldValue<Guid[]>(3));
    }
}

public sealed record CapacityForecast(DateTime MeasuredUtc, long Limit, long Used, int RetentionHours,
    RetentionPins Pins, bool Throttled, long? RequiredBytes, TimeSpan SampleDuration,
    double? IngressPerSecond, double? NetPerSecond)
{
    public long Free => Math.Max(0, Limit - Used);
    public bool Blocked => Used >= Limit || RequiredBytes > Free;
    public TimeSpan? UntilFull => Blocked ? TimeSpan.Zero :
        NetPerSecond is > 0 && Free / NetPerSecond.Value < TimeSpan.MaxValue.TotalSeconds
            ? TimeSpan.FromSeconds(Free / NetPerSecond.Value) : null;
    public long? RetentionBytes => Estimate(RetentionHours, 0);
    public long? OutageBytes => Estimate(24, Used);
    public bool RetentionRisk => RetentionBytes > Limit;
    public DateTime? OldestEligibleUtc => Pins.OldestUtc?.AddHours(RetentionHours);

    private long? Estimate(int hours, long baseline) => IngressPerSecond is { } rate
        ? (long)Math.Min(long.MaxValue / 2, Math.Ceiling(rate * (3600d * hours) + baseline)) : null;
}

// Hints live only on this reader, under the stream lock. They can reduce the
// next read, never bypass the durable quota or advance a replication checkpoint.
internal sealed class StreamBudget
{
    private Lsn? after;
    private Lsn? through;
    private long? required;

    public bool Reject(Lsn previous, CdcWindow window, DistributorCapacityException limit)
    {
        after = previous;
        through = limit.FittingRecords == 0 ? null : window.Transactions[limit.FittingRecords - 1].Position.Lsn;
        required = through is null ? limit.RequiredBytes : null;
        return through is not null;
    }

    public (Lsn? Ceiling, long? Required) ReadLimit(Lsn checkpoint, long free)
    {
        if (after != checkpoint || free >= required)
        {
            after = through = null;
            required = null;
        }
        // Metadata-only read while blocked. Keep validating SQL Server identity,
        // retention and head without fetching or staging the same rows again.
        return (free <= 0 || required.HasValue ? checkpoint : through, required);
    }
}

internal sealed class CapacityTracker(TimeProvider clock)
{
    private sealed record Reading(DateTime At, long Used, long Published);
    private readonly Queue<Reading> samples = new();
    private Reading? last;
    private RetentionPins? pins;
    private bool throttled;

    public async Task<CapacityForecast> ObserveAsync(NpgsqlConnection db, Guid stream, long used, long limit,
        int hours, long? required, CancellationToken token)
    {
        var now = clock.GetUtcNow().UtcDateTime;
        if (pins is null || now < pins.CheckedUtc || now - pins.CheckedUtc >= TimeSpan.FromSeconds(15)
            || (used >= limit || required.HasValue) && pins.OldestUtc is null && used > 0)
            pins = await RetentionPins.ReadAsync(db, stream, now, token);
        return Measure(now, used, limit, hours, required, pins);
    }

    // Publication and pruning are separate committed passes. Add each observed
    // positive delta to intake, including bursts between the 5-second samples.
    // A fresh owner learns rates anew from committed bytes, never from retries.
    internal CapacityForecast Measure(DateTime now, long used, long limit, int hours, long? required, RetentionPins blockers)
    {
        if (last is null || now < last.At || now - last.At > TimeSpan.FromMinutes(6))
        {
            samples.Clear();
            last = new(now, used, 0);
            throttled = false;
        }
        last = new(now, used, last.Published + Math.Max(0, used - last.Used));
        while (samples.Count > 0 && now - samples.Peek().At > TimeSpan.FromMinutes(6)) samples.Dequeue();
        if (samples.Count == 0 || now - samples.Last().At >= TimeSpan.FromSeconds(5)) samples.Enqueue(last);
        while (samples.Count > 1 && now - samples.ElementAt(1).At >= TimeSpan.FromMinutes(5)) samples.Dequeue();
        var first = samples.Peek();
        var duration = now - first.At;
        var ready = duration.TotalSeconds >= 30;
        throttled = used >= limit * .95 || throttled && used > limit * .9;
        return new(now, limit, used, hours, blockers, throttled, required, duration,
            ready ? (last.Published - first.Published) / duration.TotalSeconds : null,
            ready ? (used - first.Used) / duration.TotalSeconds : null);
    }
}
