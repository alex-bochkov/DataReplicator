namespace DataReplicator.Replication;

// Timers live with each condition in PostgreSQL, including the period before
// the first alert. A failover does not restart the breach or reminder clock.
internal sealed record AlertState(DateTime Since, DateTime? CriticalSince = null, DateTime? HealthySince = null,
    DateTime? LastEvent = null, string? Severity = null, string Detail = "", int Sequence = 0)
{
    internal (AlertState? Next, string? Transition) Observe(AlertSample sample, AlertPolicy policy,
        DateTime now, bool acknowledged, bool snoozed)
    {
        if (sample.Severity is null)
        {
            if (Severity is null) return (null, null);
            if (HealthySince is null) return (this with { HealthySince = now, CriticalSince = null }, null);
            if (now - HealthySince < TimeSpan.FromSeconds(policy.RecoverySeconds)) return (this, null);
            return (this with { Sequence = Sequence + 1, LastEvent = now }, "Recovered");
        }

        var age = (now - Since).TotalSeconds;
        var level = sample.Severity;
        if (sample.Duration is { } threshold)
        {
            var timed = threshold.Level(age);
            level = !sample.Immediate ? timed : timed == "Critical" ? timed : level;
        }
        DateTime? criticalSince = level == "Critical" ? CriticalSince ?? now : null;
        var next = this with { CriticalSince = criticalSince, HealthySince = null };
        // A duration or retry threshold already includes the persistence test.
        var sustain = sample.Immediate || sample.Duration is not null ? 0 : policy.SustainSeconds;
        if (level is null || age < sustain) return (next, null);
        if (criticalSince.HasValue && (now - criticalSince.Value).TotalSeconds < sustain) level = "Warning";

        string? transition = Severity is null ? "Opened"
            : Severity == "Warning" && level == "Critical" ? "Escalated"
            : !snoozed && !acknowledged && policy.ReminderMinutes > 0 &&
                now - LastEvent >= TimeSpan.FromMinutes(policy.ReminderMinutes) ? "Reminder" : null;

        // An incident keeps its peak level until confirmed recovery. It cannot
        // repeatedly page on a noisy warning/critical boundary.
        next = next with { Severity = Severity == "Critical" ? Severity : level, Detail = sample.Detail };
        if (transition is not null) next = next with { Sequence = Sequence + 1, LastEvent = now };
        return (next, transition);
    }
}
