namespace DataReplicator.Replication;

// A missing sample means unknown. An explicit sample with no severity means
// healthy. Only the latter may start a recovery timer.
internal sealed record AlertSample(Guid PipelineId, string Pipeline, string Rule, string? Severity, string Detail,
    bool Immediate = false, Threshold? Duration = null)
{
    internal static AlertSample Scheduler(TimeSpan age, AlertPolicy policy) =>
        new(Guid.Empty, "Cluster", "Scheduler heartbeat", policy.Scheduler.Level(age.TotalSeconds),
            $"The last scheduler heartbeat was {age.TotalSeconds:N0} seconds ago.", Immediate: true);
}

internal static class AlertRules
{
    // Store one outage per distributor alias even when multiple independent
    // streams and each of their subscribers report the same connection failure.
    public static AlertSample? Distributor(string alias, IEnumerable<PipelineView> members, AlertPolicy policy)
    {
        var instances = members.ToArray();
        var failed = instances.Where(v => v.ReaderDistributorOffline || v.ApplyDistributorOffline).ToArray();
        if (failed.Length == 0 && !instances.Any(v => v.CapturedAt.HasValue || v.DistributedThrough is not null ||
            v.Phase == PipelinePhase.AwaitingSnapshot && v.Reader is not null)) return null;
        int retries = failed.Select(v => Math.Max(v.ReaderDistributorOffline ? v.ReaderRetries : 0,
            v.ApplyDistributorOffline ? v.ApplyRetries : 0)).DefaultIfEmpty().Max();
        var level = policy.Retries.Level(retries);
        return new(Guid.Empty, alias, $"Distributor unavailable ({alias})", failed.Length == 0 ? null : level ?? "Warning",
            $"Check the PostgreSQL distributor connection. Affected pipelines: {failed.Length}.", level is not null, policy.Failure);
    }

    public static List<AlertSample> Evaluate(PipelineDefinition pipeline, PipelineView view, AlertPolicy policy,
        DateTime now, bool sourceOwner = true, bool streamOwner = true)
    {
        var samples = new List<AlertSample>();
        void Add(string rule, string? severity, string detail, bool immediate = false, Threshold? duration = null) =>
            samples.Add(new(pipeline.Id, pipeline.Name, rule, severity, detail, immediate, duration));

        void Measure(string rule, TimeSpan? value, Threshold limits, bool duration = false, bool lower = false)
        {
            if (value is not { } age) return;
            Add(rule, limits.Level(age.TotalSeconds, lower), $"{rule} measured {Math.Max(0, age.TotalSeconds):N0} seconds.", duration);
        }

        void Worker(string name, WorkerPulse? pulse, bool busy, bool checkProgress)
        {
            if (pulse is null) return;
            var age = pulse.HeartbeatAge(now);
            Measure(name + " heartbeat", age, busy ? policy.LongOperation : policy.Worker, duration: true);
            if (checkProgress && age.TotalSeconds < policy.Worker.Warning)
                Measure(name + " stalled", pulse.StalledFor(now) ?? TimeSpan.Zero, policy.NoProgress, duration: true);
        }

        if (sourceOwner && view.Cdc is { } cdc)
        {
            var unavailable = cdc.Unavailable || now - cdc.CheckedAtUtc > TimeSpan.FromMinutes(1);
            Add("CDC monitoring unavailable", unavailable ? "Warning" : null,
                cdc.Issue ?? "No fresh SQL Server CDC health sample. Check connectivity and monitoring permissions.");
            if (!unavailable)
            {
                Add("CDC disabled", cdc.Enabled == false ? "Critical" : null, "SQL Server CDC is disabled.", true);
                if (cdc.Enabled == true)
                {
                    Add("CDC scan error", cdc.HasErrors ? "Critical" : null, cdc.Issue ?? "The latest CDC scan failed.");
                    Measure("CDC scan age", cdc.ScanAge, policy.CdcScan, duration: true);
                    if (!cdc.HasErrors && cdc.ScanAge?.TotalSeconds < policy.CdcScan.Warning)
                        Measure("CDC capture latency", cdc.CaptureLatency ?? TimeSpan.Zero, policy.CaptureLag);
                }
            }
        }

        if (streamOwner && pipeline.Distributor is not null)
        {
            Worker("Reader", view.Reader, false, view.CaptureError is null && view.Forecast?.Blocked != true);
            if (view.Reader is not null)
            {
                Add("Capture integrity", view.CaptureIntegrityFailure ? "Critical" : null,
                    "Capture stopped at a CDC gap, ordering error or schema change. Review source history before resuming.", true);
                if (!view.CaptureIntegrityFailure && !view.ReaderDistributorOffline)
                    Failure("Reader failure", view.CaptureError is not null, view.ReaderRetries,
                        "Check source and distributor connectivity, capacity and capture status.");
            }
            if (!view.ReaderDistributorOffline && view.CapacityBytes is > 0 && view.BacklogBytes is { } bytes)
            {
                var percent = 100d * bytes / view.CapacityBytes.Value;
                var level = policy.Capacity.Level(percent);
                var detail = $"Retained payload consumes {percent:N1}% of the stream budget.";
                var forecast = view.Forecast;
                if (forecast?.Blocked == true)
                {
                    level = "Critical";
                    detail += " Capture is waiting for space. Check SQL Server CDC retention now.";
                }
                else if (forecast?.UntilFull is { } remaining)
                {
                    var projected = policy.TimeToCapacity.Level(remaining.TotalSeconds, descending: true);
                    if (projected == "Critical" || level is null) level = projected;
                    detail += $" Estimated time to capacity is {remaining.TotalMinutes:N1} minutes.";
                }
                if (forecast?.RetentionRisk == true)
                {
                    level ??= "Warning";
                    detail += $" At recent intake, {forecast.RetentionHours} hours of retention exceeds the budget.";
                }
                if (forecast?.Pins.Blocked > 0)
                    detail += $" Subscribers holding the oldest record: {forecast.Pins.Blocked}.";
                // Keep a single incident per stream. A new owner warming up its
                // rate history cannot establish recovery from a prior forecast.
                if (level is not null || forecast is null || forecast.NetPerSecond.HasValue)
                    Add("Distributor capacity", level, detail, immediate: forecast?.Blocked == true);
            }
            if (view.CaptureError is null)
                Measure("Distributor lag", view.DistributionLag, policy.CaptureLag);
        }

        if (streamOwner && view.RetentionMargin is { } margin &&
            (view.DistributionLag ?? view.ApplyLag) is { } lag)
        {
            // A new capture has almost no history. Low margin matters once
            // the consumer has actually fallen behind the CDC high watermark.
            if (lag.TotalSeconds >= 60) Measure("CDC retention margin", margin, policy.Retention, lower: true);
            else Add("CDC retention margin", null, "");
        }

        if (view.Reconciliation is { } check)
        {
            if (check.OpenTables is { } open)
                Add("Reconciliation mismatch", open > 0 ? "Critical" : null,
                    $"Incremental checks found differences on {open} table(s). Review Reconciliation and run full validation.", true);
            Add("Reconciliation incomplete", check.Error is not null ? "Warning" : null,
                "The last incremental check could not complete. Check CDC progress, permissions and target connectivity.");
        }

        var busy = view.Phase is PipelinePhase.Loading or PipelinePhase.Validating
            or PipelinePhase.CatchingUp or PipelinePhase.Publishing;
        var streaming = view.Phase == PipelinePhase.Streaming && !view.Paused;
        var failed = view.Phase is PipelinePhase.Retrying or PipelinePhase.Waiting || view.Error is not null;
        Worker(pipeline.Distributor is null ? "Direct worker" : "Apply worker", view.Apply, busy, streaming && !failed);

        if (view.Phase != PipelinePhase.Waiting || view.Detail is not null)
        {
            var blocked = view.Phase == PipelinePhase.ReinitializationRequired;
            if (!busy && view.Phase != PipelinePhase.Retrying)
                Add("Reinitialization required", blocked ? "Critical" : null,
                    "Check CDC retention, schema and checkpoint history before starting another snapshot.", true);
            if (!busy)
                Add("Apply integrity", view.ApplyIntegrityFailure ? "Critical" : null,
                    "A commit, checksum, ordering or row-count check failed. Inspect the pipeline and failed LSN.", true);
            if (!busy && !blocked && !view.ApplyIntegrityFailure && !view.ApplyDistributorOffline)
                Failure("Delivery failure", failed, view.ApplyRetries,
                    "Check the pipeline error, endpoint connectivity and target lock.");
            if (!busy && !failed)
            {
                var mismatch = view.Tables?.Any(t => t.Validation?.Matches == false) == true;
                Add("Validation mismatch", mismatch ? "Critical" : null, "Validation found missing, extra or changed target rows.", true);
                Add("Pipeline paused", view.Paused && !blocked ? "Warning" : null,
                    "Delivery remains paused. Check the maintenance window and retained history.", duration: policy.Pause);
            }
        }

        if (streaming && !failed)
        {
            Measure("Target apply lag", view.ApplyLag, policy.TargetLag);
            if (view.EndToEndLag is { } total)
            {
                var level = policy.EndToEndLag.Level(total.TotalSeconds);
                // A shared upstream delay must not also page every subscriber.
                // Emit the combined alarm only when it adds severity.
                var stages = new[] { policy.TargetLag.Level(view.ApplyLag?.TotalSeconds ?? 0),
                    policy.CaptureLag.Level(view.DistributionLag?.TotalSeconds ?? 0),
                    policy.CaptureLag.Level(view.Cdc?.CaptureLatency?.TotalSeconds ?? 0) };
                if (level is null || !stages.Any(s => s == "Critical" || s == level))
                    Measure("End-to-end lag", total, policy.EndToEndLag);
            }
            if (pipeline.Distributor is not null && view.Backlog.HasValue)
                Measure("Distributor backlog", view.BacklogSinceUtc is { } start ? now - start : TimeSpan.Zero,
                    policy.Backlog, duration: true);
        }
        return samples;

        void Failure(string rule, bool failed, int retries, string message)
        {
            var severity = failed ? policy.Retries.Level(retries) : null;
            Add(rule, failed ? severity ?? "Warning" : null, message + $" Consecutive retries: {retries}.",
                immediate: severity is not null, duration: policy.Failure);
        }
    }
}
