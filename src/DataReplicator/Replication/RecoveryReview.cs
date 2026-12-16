namespace DataReplicator.Replication;

internal enum RecoveryStep { Blocked, Pause, Repair, Replace, Resume, Validate }

internal sealed record RecoverySource(SourceSchema Schema, Lsn Head,
    IReadOnlyDictionary<string, Lsn> Minimums, IReadOnlyList<string> Gaps);
internal sealed record RecoveryPeer(Guid Id, Lsn? Snapshot, Lsn? Applied);

internal sealed record RecoveryReview(PipelineDefinition Definition, PipelineState Target, StreamState? Stream,
    RecoverySource Source, IReadOnlyList<RecoveryPeer> Subscribers, RecoveryStep Step, string Reason)
{
    public bool RequiresName => Step is RecoveryStep.Replace or RecoveryStep.Repair;

    // Bind approval to the reviewed action, mapping and durable recovery state. Capture and
    // SQL Server can advance while paused. Normal validation can also follow a moving target.
    public string Fingerprint(long revision) => BoundPipeline.Fingerprint(new
    {
        revision, Definition, Step, Reason, Source.Gaps, Target.Signature, Target.Paused, Target.ReinitializeReason,
        Floor = RequiresName ? Stream?.Floor.ToString() : null,
        Checkpoint = Step == RecoveryStep.Validate ? null : Target.Checkpoint?.Lsn.ToString(),
        Snapshot = Stream?.Snapshot?.ToString(),
        Ack = Step == RecoveryStep.Validate ? null : Stream?.Acknowledged?.ToString(),
        Stream?.PersistedSignature,
        Source.Schema.DatabaseId, Source.Schema.RecoveryFork,
        Peers = Subscribers.Select(s => s.Id).ToArray()
    });

    public static RecoveryReview Assess(PipelineDefinition definition, PipelineState target, StreamState? stream,
        RecoverySource source, IReadOnlyList<RecoveryPeer> subscribers, bool checkpointProven)
    {
        RecoveryReview Plan(RecoveryStep step, string reason) =>
            new(definition, target, stream, source, subscribers, step, reason);
        RecoveryReview Stop(string reason) => Plan(RecoveryStep.Blocked, reason);
        RecoveryReview AfterPause(RecoveryStep step, string reason) => target.Paused
            ? Plan(step, reason)
            : Plan(RecoveryStep.Pause, reason + " Pause delivery first, then review the saved checkpoint again.");

        if (target.Checkpoint is not { } position || position.Lsn.IsZero || target.Signature is null)
            return Stop("No verified destination checkpoint. Restore the data and metadata together. For a new pipeline, initialize from the pipeline page.");
        var applied = position.Lsn;
        if (source.Head.IsZero || source.Head < applied || source.Head < stream?.Captured.Lsn
            || source.Head < stream?.Acknowledged || source.Head < stream?.Snapshot)
            return Stop("SQL Server is behind a saved position. Verify the primary, restore lineage and CDC capture progress.");
        if (definition.Distributor is not null)
        {
            if (stream?.Snapshot is not { IsZero: false } snapshot || stream.Floor.IsZero
                || stream.Captured.Lsn < stream.Floor || stream.Acknowledged is { IsZero: true }
                || stream.Acknowledged > stream.Captured.Lsn && stream.Acknowledged != snapshot)
                return Stop("Incomplete or inconsistent stream history. Restore a consistent distributor before continuing.");
            if (applied > stream.Captured.Lsn && applied != snapshot)
                return Stop("The destination is ahead of capture without a matching snapshot. Recover the distributor and verify its backup.");
            if (applied < stream.Floor)
                return AfterPause(RecoveryStep.Replace, "The destination predates the retained floor. Prefer a compatible backup. A replacement snapshot can recover current rows only.");
            if (!checkpointProven)
                return Stop("The target position has no matching retained commit, floor or recorded boundary. Review restore history before continuing.");
        }

        if (source.Gaps.Count != 0)
        {
            if (stream is not null && stream.Snapshot > stream.Captured.Lsn && stream.Snapshot == applied
                && source.Minimums.Values.All(minimum => minimum <= applied))
                return Stop("This subscriber already has a newer snapshot. Verify its acknowledgement and the other subscribers before repeating a snapshot.");
            return AfterPause(RecoveryStep.Replace, "The current CDC interval cannot be replayed. Review all subscribers and any source DDL before replacing rows.");
        }

        if (stream is not null && (stream.Acknowledged > applied || target.ReinitializeReason == ReplicationEngine.SubscriberHistoryMismatch))
        {
            if (stream.Acknowledged is null || stream.Acknowledged < applied || stream.Snapshot > applied
                || target.ReinitializeReason is not null and not ReplicationEngine.SubscriberHistoryMismatch
                || target.Validation.Any(result => !result.Matches))
                return Stop("The histories cannot be repaired safely. Restore a consistent backup and review the subscriber snapshot and last row comparison.");
            return AfterPause(RecoveryStep.Repair, "Reconcile only the distributor acknowledgement with the restored target and clear its history warning. The destination checkpoint and rows stay unchanged.");
        }

        if (target.ReinitializeReason is not null)
            return AfterPause(RecoveryStep.Replace, "The destination requires a new snapshot. Review the recorded failure and restore options before replacing rows.");
        if (target.Validation.Any(result => !result.Matches) && target.Paused)
            return Stop("The last row comparison found differences. Resolve the discrepancy before resuming.");
        return target.Paused
            ? Plan(RecoveryStep.Resume, "Replay from the authoritative destination checkpoint. After catch-up, compare all rows.")
            : Plan(RecoveryStep.Validate, "Delivery is enabled. Run a full comparison at a common CDC boundary and review every table.");
    }
}
