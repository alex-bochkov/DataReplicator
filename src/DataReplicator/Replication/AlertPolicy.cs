namespace DataReplicator.Replication;

public sealed record Threshold(int Warning, int Critical)
{
    internal string? Level(double value, bool descending = false) =>
        (descending ? value <= Critical : value >= Critical) ? "Critical" :
        (descending ? value <= Warning : value >= Warning) ? "Warning" : null;
}

public sealed record AlertPolicy
{
    public Threshold Application { get; init; } = new(30, 60);
    public Threshold Scheduler { get; init; } = new(15, 60);
    public Threshold Worker { get; init; } = new(60, 180);
    public Threshold NoProgress { get; init; } = new(120, 300);
    public Threshold LongOperation { get; init; } = new(300, 900);
    public Threshold Failure { get; init; } = new(60, 300);
    public Threshold Pause { get; init; } = new(300, 900);
    public Threshold Retries { get; init; } = new(3, 10);
    public Threshold CdcScan { get; init; } = new(60, 180);
    public Threshold CaptureLag { get; init; } = new(30, 120);
    public Threshold TargetLag { get; init; } = new(60, 300);
    public Threshold EndToEndLag { get; init; } = new(120, 600);
    public Threshold Backlog { get; init; } = new(300, 900);
    public Threshold Retention { get; init; } = new(7200, 1800);
    public Threshold Capacity { get; init; } = new(80, 95);
    public Threshold TimeToCapacity { get; init; } = new(14400, 3600);
    public int SustainSeconds { get; init; } = 15;
    public int RecoverySeconds { get; init; } = 30;
    public int ReminderMinutes { get; init; } = 60;

    public void Validate()
    {
        static bool Valid(Threshold? t, int max = 604800) =>
            t is { Warning: >= 1 } && t.Warning < t.Critical && t.Critical <= max;
        if (SustainSeconds is < 0 or > 3600 || RecoverySeconds is < 1 or > 3600 || ReminderMinutes is < 0 or > 10080
            || !Valid(Capacity, 100) || !Valid(Retries, 1000)
            || TimeToCapacity is null || !Valid(new(TimeToCapacity.Critical, TimeToCapacity.Warning))
            || Retention is null || !Valid(new(Retention.Critical, Retention.Warning))
            || new[] { Application, Scheduler, Worker, NoProgress, LongOperation, Failure, Pause, CdcScan, CaptureLag,
                TargetLag, EndToEndLag, Backlog }.Any(t => !Valid(t)))
            throw new ReplicationException("Check threshold ranges. Critical must exceed warning except for CDC retention margin and time to capacity, where lower values are more urgent.");
    }
}

public sealed record NotificationMessage(Guid EventId, Guid IncidentId, string Pipeline, string Rule,
    string Severity, string Transition, string Detail, DateTime OccurredAtUtc);

public sealed record AlertIncident(Guid Id, Guid PipelineId, string Pipeline, string Rule, string Severity,
    string Detail, DateTime OpenedUtc, DateTime? ClosedUtc, DateTime? AcknowledgedUtc, DateTime? SnoozedUntilUtc,
    string Delivery);
