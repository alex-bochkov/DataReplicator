using Npgsql;

namespace DataReplicator.Replication;

public sealed partial class ReplicationEngine
{
    // Names may differ even if DNS aliases point to the same server.
    private static async Task CheckSeparateAsync(NpgsqlConnection distributor, NpgsqlConnection target, CancellationToken token)
    {
        if (distributor.Database != target.Database) return;
        static async Task<string> ServerAsync(NpgsqlConnection db, CancellationToken token)
        {
            await using var cmd = new NpgsqlCommand(
                "SELECT concat(inet_server_addr(), ':', inet_server_port(), '/', current_database())", db);
            return (string)(await cmd.ExecuteScalarAsync(token))!;
        }
        if (await ServerAsync(distributor, token) == await ServerAsync(target, token))
            throw new ReplicationException("Use separate databases for the distributor and destination.");
    }

    internal async Task<bool> CaptureAsync(PipelineDefinition pipeline, PipelineRun run, CancellationToken token)
    {
        var options = settings.Value;
        await using var db = await connections.Distributor(pipeline.Distributor!).OpenConnectionAsync(token);
        var store = new PostgresDistributor(db, pipeline);
        await store.EnsureAsync(token);
        await using var tx = await db.BeginTransactionAsync(token);
        if (!await store.LockAsync(false, token)) return false;
        var state = await store.ReadAsync(token);
        if (state is null) return false; // First subscriber still awaiting its snapshot.
        run.SetStream(state);
        var freed = await store.PruneAsync(options.RetentionHours, token);
        if (freed > 0)
        {
            // Commit cleanup independently, even if the next window exceeds quota.
            await tx.CommitAsync(token);
            return true;
        }

        var plan = CapturePlan.Create(pipeline, state.Schema);
        var source = Source(pipeline.Source);
        CdcWindow window;
        try
        {
            window = await source.ReadWindowAsync(plan, state.Captured, null, token);
        }
        catch (ReinitializationRequiredException)
        {
            var live = await source.InspectAsync(token);
            if (SqlServerSource.Signature(live, pipeline) != plan.SourceSignature
                || !await store.TryRebaseAsync(state, token))
            {
                if (await SchemaReview.RecordAsync(db, connections, pipeline, state, live, token))
                    await tx.CommitAsync(token);
                throw;
            }
            await tx.CommitAsync(token);
            return true;
        }
        await store.PublishAsync(state, window, options.DistributorLimitMiB * 1024L * 1024, token);
        await tx.CommitAsync(token);
        run.SetCaptured(plan, window);
        return window.Through.Lsn < window.Head.Lsn;
    }

    private static async Task<StreamState> CheckSubscriberAsync(PostgresDistributor store, Position checkpoint, CancellationToken token)
    {
        var state = await store.ReadAsync(token);
        if (state?.Snapshot is null || checkpoint.Lsn < state.Floor || state.Acknowledged > checkpoint.Lsn
            || (checkpoint.Lsn > state.Captured.Lsn && checkpoint.Lsn != state.Snapshot))
            throw new ReinitializationRequiredException("The distributor and destination histories do not match. Check retention and restores.");
        return state;
    }

    private async Task<bool> SubscribeAsync(PipelineDefinition definition, PostgresTarget target, PipelineState state,
        PipelineRun run, PipelineAction? action, CancellationToken token)
    {
        await using var db = await connections.Distributor(definition.Distributor!).OpenConnectionAsync(token);
        var store = new PostgresDistributor(db, definition);
        var checkpoint = state.Checkpoint!;
        var stream = await CheckSubscriberAsync(store, checkpoint, token);
        run.SetStream(stream);
        var bound = (await BindSchemaAsync(definition, stream.Schema, target, null, token)).RequireSignature(state.Signature);

        // A previous process may have committed to the target and died before
        // acknowledging. Repair the hint from the authoritative target, never vice versa.
        if (stream.Acknowledged != checkpoint.Lsn)
        {
            await store.AcknowledgeAsync(checkpoint, token);
            run.SetStream(await CheckSubscriberAsync(store, checkpoint, token));
        }
        if (state.Paused)
        {
            if (action == PipelineAction.Validate) run.SetActionError("Resume this subscriber before validation.");
            return false;
        }
        if (action == PipelineAction.Validate)
        {
            var source = Source(definition.Source);
            if (SqlServerSource.Signature(await source.InspectAsync(token), definition) != bound.SourceSignature)
                throw new ReinitializationRequiredException("The source schema changed before validation.");
            await db.CloseAsync();
            await ValidateAsync(bound, source, target, checkpoint, run, token);
            return true;
        }

        var budget = settings.Value.WindowTransactions;
        var reached = await DrainAsync(bound, target, store, stream, checkpoint, null, budget, run, token);
        if (state.LastError is not null && reached == checkpoint && checkpoint.Lsn >= stream.Captured.Lsn)
        {
            await target.ClearFailureAsync(token);
            run.ClearFailure();
        }
        return reached.Lsn < stream.Captured.Lsn;
    }

    private async Task AlignSubscriberAsync(BoundPipeline bound, PostgresTarget target, Position checkpoint,
        Position marker, PipelineRun run, CancellationToken token)
    {
        // Stop exactly at the upper boundary of the reconciled snapshot,
        // even if the publisher has already overtaken it.
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(TimeSpan.FromSeconds(settings.Value.MarkerTimeoutSeconds));
        var definition = bound.Definition;
        while (true)
        {
            await using (var db = await connections.Distributor(definition.Distributor!).OpenConnectionAsync(timeout.Token))
            {
                var store = new PostgresDistributor(db, definition);
                var stream = await CheckSubscriberAsync(store, checkpoint, timeout.Token);
                if (stream.Captured.Lsn >= marker.Lsn)
                {
                    await DrainAsync(bound, target, store, stream, checkpoint, marker, int.MaxValue, run, timeout.Token);
                    return;
                }
            }
            if (!await CaptureAsync(definition, run, timeout.Token)) await Task.Delay(100, timeout.Token);
        }
    }

    private static async Task<Position> DrainAsync(BoundPipeline bound, PostgresTarget target,
        PostgresDistributor store, StreamState stream, Position checkpoint, Position? marker, int budget,
        PipelineRun run, CancellationToken token)
    {
        var through = marker?.Lsn ?? stream.Captured.Lsn;
        var initial = checkpoint;
        while (checkpoint.Lsn < through && budget-- > 0 && (marker is not null || !run.HasPending))
        {
            var next = await store.NextAsync(bound, checkpoint.Lsn, stream.Captured.Lsn, token);
            // A marker may fall in an interval containing no mapped rows.
            if (marker is not null && next.Position.Lsn > marker.Lsn)
                next = new CdcTransaction(marker, []);
            await target.AdvanceAsync(checkpoint, next.Position, bound.Signature, bound,
                next.Changes.Count == 0 ? null : next, token);
            checkpoint = next.Position;
            run.SetApplied(checkpoint, next.Changes);
        }
        if (checkpoint != initial)
        {
            await store.AcknowledgeAsync(checkpoint, token);
            if (await store.ReadAsync(token) is { } latest) run.SetStream(latest);
        }
        return checkpoint;
    }
}
