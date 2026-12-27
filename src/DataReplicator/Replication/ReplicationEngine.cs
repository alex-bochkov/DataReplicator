using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Replication;

public sealed partial class ReplicationEngine(
    DatabaseConnections connections, IOptions<ReplicationOptions> settings, ILogger<ReplicationEngine> logger)
{
    public async Task<IReadOnlyList<SourceTable>> DiscoverAsync(string endpoint, CancellationToken token)
    {
        var source = await Source(endpoint).InspectAsync(token);
        CheckSource(source);
        return source.Tables.Where(table => table.CaptureInstance != SqlServerSource.LegacyMarkerCapture).ToArray();
    }

    public async Task<string> TestTargetAsync(string endpoint, CancellationToken token)
    {
        await using var connection = await connections.Target(endpoint).OpenConnectionAsync(token);
        return connection.Database;
    }

    public async Task CheckDefinitionAsync(PipelineDefinition pipeline, CancellationToken token)
    {
        PipelineCatalog.ValidateCatalog([pipeline], settings.Value);
        var source = Source(pipeline.Source);
        await using var connection = await connections.Target(pipeline.Target).OpenConnectionAsync(token);
        if (pipeline.Distributor is { } name)
        {
            await using var db = await connections.Distributor(name).OpenConnectionAsync(token);
            await CheckSeparateAsync(db, connection, token);
        }

        // Exercise the real DDL, permissions and binding checks without leaving
        // empty tables behind if setup is abandoned or the catalog rejects it.
        var schema = await source.InspectAsync(token);
        var target = new PostgresTarget(connection, pipeline.Id);
        await using var transaction = await target.BeginWriteAsync(token);
        await BindSchemaAsync(pipeline, schema, target, transaction, token, createMissing: true);
        await transaction.RollbackAsync(token);
    }

    // A disabled database or a server changing roles may come back quickly.
    // Authentication, missing databases and exhausted connection slots keep
    // the ordinary backoff. Classify this only while opening the target.
    internal static bool TargetUnavailable(Exception error) => error switch
    {
        PostgresException pg => pg.SqlState is "55000" or "57P01" or "57P02" or "57P03" or "08001" or "08006",
        NpgsqlException npgsql => npgsql.IsTransient,
        TimeoutException => true,
        _ => false
    };

    internal async Task<bool> RunAsync(
        PipelineDefinition pipeline, PipelineRun run, PipelineAction? action, CancellationToken token)
    {
        NpgsqlConnection opened;
        try
        {
            opened = await connections.Target(pipeline.Target).OpenConnectionAsync(token);
        }
        catch (Exception error) when (!token.IsCancellationRequested && TargetUnavailable(error))
        {
            run.SetFailure(error, reinitialize: false, fromAction: action is not null, targetUnavailable: true);
            logger.LogWarning("Pipeline {PipelineId} cannot open its target. {Description}",
                pipeline.Id, ReplicationErrors.Describe(error));
            return false;
        }
        await using var connection = opened;
        var target = new PostgresTarget(connection, pipeline.Id);
        if (!await target.TryLockAsync(token))
        {
            run.SetPhase(PipelinePhase.Waiting, "Another worker holds this pipeline's destination lock.");
            if (action is not null)
            {
                run.SetActionError("The action could not start while another worker held the pipeline lock.");
            }

            return false;
        }

        try
        {
            run.SetApplyOwner(Environment.MachineName);
            await target.EnsureStateAsync(token);
            var state = await target.ReadStateAsync(null, forUpdate: false, token);
            run.SetState(state);
            if (action is PipelineAction.Pause or PipelineAction.Resume)
            {
                if (action == PipelineAction.Resume && state.ReinitializeReason is not null)
                {
                    run.SetActionError("Initialize the pipeline with a new snapshot before resuming.");
                    return false;
                }

                await target.SetPausedAsync(action == PipelineAction.Pause, token);
                state = state with { Paused = action == PipelineAction.Pause };
                run.SetState(state);
            }

            try
            {
                var source = Source(pipeline.Source);
                if (action == PipelineAction.Initialize)
                {
                    await InitializeAsync(pipeline, source, target, state, run, token);
                    return true;
                }

                if (state.Checkpoint is null && state.ReinitializeReason is null && pipeline.Distributor is { } distributor)
                {
                    await using var db = await OpenDistributorAsync(distributor, token);
                    var store = new PostgresDistributor(db, pipeline);
                    await store.EnsureAsync(token);
                    if ((await store.ReadAsync(token))?.Snapshot is not null)
                        throw new ReinitializationRequiredException("A registered subscriber has no destination checkpoint. Verify target metadata and restore history before initializing.");
                }

                if (state.ReinitializeReason is not null || state.Checkpoint is null)
                {
                    if (action == PipelineAction.Validate)
                    {
                        run.SetActionError("Validation requires an initialized, running pipeline.");
                    }

                    return false;
                }

                if (pipeline.Distributor is not null)
                {
                    return await SubscribeAsync(pipeline, target, state, run, action, token);
                }

                var bound = await BindRunningAsync(pipeline, source, target, state.Signature, token);
                if (state.Paused)
                {
                    if (action == PipelineAction.Validate)
                    {
                        run.SetActionError("Validation requires an initialized, running pipeline.");
                    }

                    using var health = await source.ReadWindowAsync(bound, state.Checkpoint, state.Checkpoint.Lsn, token);
                    run.SetWindow(bound, health, showPending: false);
                    return false;
                }

                if (action == PipelineAction.Validate)
                {
                    await ValidateAsync(bound, source, target, state.Checkpoint, run, token);
                    return true;
                }

                using var window = await source.ReadWindowAsync(bound, state.Checkpoint, null, token);
                run.SetWindow(bound, window);
                var reached = await ApplyLiveAsync(bound, target, window, state.Checkpoint, run,
                    stopForAction: true, token);
                if (state.LastError is not null && reached == state.Checkpoint && reached.Lsn == window.Head.Lsn)
                {
                    await target.ClearFailureAsync(token);
                    run.ClearFailure();
                }
                return reached.Lsn < window.Head.Lsn;
            }
            catch (Exception exception) when (!token.IsCancellationRequested)
            {
                var reinitialize = exception is ReinitializationRequiredException && action != PipelineAction.Initialize;
                run.SetFailure(exception, reinitialize, action is not null);
                logger.LogWarning("Pipeline {PipelineId} reported {ErrorType}. {Description}",
                    pipeline.Id, exception.GetType().Name, ReplicationErrors.Describe(exception));
                try
                {
                    await target.SaveFailureAsync(exception, reinitialize, token);
                }
                catch (Exception persistError) when (!token.IsCancellationRequested)
                {
                    logger.LogWarning("Pipeline {PipelineId} could not persist its failure ({ErrorType}).",
                        pipeline.Id, persistError.GetType().Name);
                }

                return false;
            }
        }
        finally
        {
            await target.UnlockAsync();
        }
    }

    private async Task InitializeAsync(PipelineDefinition definition, SqlServerSource source, PostgresTarget target,
        PipelineState previous, PipelineRun run, CancellationToken token)
    {
        run.StartLoad();
        var schema = await source.InspectAsync(token);
        await using var transaction = await target.BeginWriteAsync(token);
        var bound = await BindSchemaAsync(definition, schema, target, transaction, token, createMissing: true);
        long[] counts;
        SnapshotBoundary boundary;
        await using (var fence = await source.StartFenceAsync(bound, token))
        {
            (counts, boundary) = await StageAsync(bound, source, target, transaction, fence, null, run, token);
        }
        var checkpoint = boundary.Upper;

        if ((previous.Signature == bound.Signature || previous.Signature == bound.LegacySignature)
            && previous.Checkpoint?.Lsn > checkpoint.Lsn)
        {
            throw new ReplicationException("The snapshot is older than the destination checkpoint. Verify source restore history.");
        }

        run.SetPhase(PipelinePhase.Publishing, "Publishing the staged tables and the checkpoint together.");
        await target.LockForPublishAsync(bound, transaction, token);
        var current = await BindAsync(definition, source, target, transaction, token);
        if (current.Signature != bound.Signature)
        {
            throw new ReplicationException("The source or destination schema changed during the initial load. Start a new snapshot.");
        }

        await target.PublishAsync(bound, previous, checkpoint, counts, transaction, token);
        if (definition.Distributor is { } distributor)
        {
            await using var db = await OpenDistributorAsync(distributor, token);
            await CheckSeparateAsync(db, target.Connection, token);
            var store = new PostgresDistributor(db, definition);
            var selected = definition.Tables.Select(t => t.CaptureInstance).ToHashSet();
            var projection = schema with { Tables = schema.Tables.Where(t => selected.Contains(t.CaptureInstance)).ToArray() };
            using var sql = connections.Source(definition.Source);
            await store.RegisterAsync(projection, sql.Database, checkpoint, token, boundary);
            await transaction.CommitAsync(token);
            await store.AcknowledgeAsync(checkpoint, token);
        }
        else
        {
            await transaction.CommitAsync(token);
        }
        run.ClearFailure();
        run.SetState(await target.ReadStateAsync(null, forUpdate: false, token));
    }

    // A consistent source snapshot can already include some changes above
    // the asynchronous CDC low point. Converge a private keyed copy to the
    // verified upper point. Live writes retain their strict row-count checks.
    private async Task<(long[] Counts, SnapshotBoundary Range)> StageAsync(
        BoundPipeline bound, SqlServerSource source, PostgresTarget target, NpgsqlTransaction transaction,
        SqlServerSource.SourceFence fence, Position? validationHead, PipelineRun run, CancellationToken token)
    {
        var counts = new long[bound.Tables.Length];
        foreach (var table in bound.Tables)
        {
            await target.CreateStageAsync(table, transaction, token);
            await using var select = source.SnapshotQuery(fence, table);
            counts[table.Index] = await target.CopyAsync(select, table, rows =>
            {
                if (validationHead is null) run.SetCopied(table, rows);
                else run.BeatApply();
            }, token);
            await target.KeyStageAsync(table, transaction, token);
            run.BeatApply();
        }
        if (validationHead is null)
            run.SetPhase(PipelinePhase.CatchingUp, "Reconciling the source snapshot with the CDC timeline.");
        var upper = validationHead ?? await WaitForMarkerAsync(source, fence, run, token);
        var through = fence.Lower;
        while (through.Lsn < upper.Lsn)
        {
            using var window = await source.ReadWindowAsync(bound, through, upper.Lsn, token);
            if (window.Head.Lsn < upper.Lsn || window.Through.Lsn <= through.Lsn || window.Through.Lsn > upper.Lsn)
                throw new ReplicationException("CDC no longer covers the snapshot boundary. The staged copy was discarded.");
            if (validationHead is null) run.SetWindow(bound, window, showPending: false);
            foreach (var changes in window.Transactions)
            {
                await target.ReconcileStageAsync(bound, changes, counts, transaction, token);
                run.BeatApply();
            }
            through = window.Through;
        }
        if (through != upper)
            throw new ReplicationException("The CDC endpoint changed during snapshot reconciliation.");
        foreach (var table in bound.Tables)
        {
            if (await target.CountAsync(table.StageSql, transaction, token) != counts[table.Index])
                throw new ReplicationException($"Staging row counts did not reconcile for {table.Mapping.TargetName}.");
            run.BeatApply();
        }
        return (counts, new SnapshotBoundary(fence.Lower, upper, fence.AnchorTime));
    }

    private async Task<Position> WaitForMarkerAsync(SqlServerSource source, SqlServerSource.SourceFence fence,
        PipelineRun run, CancellationToken token)
    {
        // A quiet database can legitimately take several minutes to advance.
        // The source enforces the same deadline on its read-only polling loop.
        run.BeatApply(TimeSpan.FromSeconds(settings.Value.MarkerTimeoutSeconds));
        try { return await source.WaitForUpperAsync(fence, token); }
        finally { run.BeatApply(); }
    }

    private async Task ValidateAsync(BoundPipeline bound, SqlServerSource source, PostgresTarget target,
        Position checkpoint, PipelineRun run, CancellationToken token)
    {
        run.SetPhase(PipelinePhase.Validating, "Aligning both databases at a validation marker.");
        await using var fence = await source.StartFenceAsync(bound, token);
        var marker = await WaitForMarkerAsync(source, fence, run, token);
        if (marker.Lsn < checkpoint.Lsn)
            throw new ReinitializationRequiredException("Validation marker precedes the target checkpoint.");
        if (bound.Definition.Distributor is not null)
        {
            await AlignSubscriberAsync(bound, target, checkpoint, marker, run, token);
            await using var db = await OpenDistributorAsync(bound.Definition.Distributor, token);
            var store = new PostgresDistributor(db, bound.Definition);
            await store.EnsureAsync(token);
            await store.RecordMarkerAsync("validation", new SnapshotBoundary(fence.Lower, marker, fence.AnchorTime), token);
        }
        else
        {
            while (checkpoint.Lsn < marker.Lsn)
            {
                using var window = await source.ReadWindowAsync(bound, checkpoint, marker.Lsn, token);
                if (window.Head.Lsn < marker.Lsn || window.Through.Lsn <= checkpoint.Lsn)
                    throw new ReplicationException("CDC no longer covers the validation endpoint.");
                run.SetWindow(bound, window);
                checkpoint = await ApplyLiveAsync(bound, target, window, checkpoint, run, stopForAction: false, token);
            }
        }

        await using var transaction = await target.BeginValidationAsync(token);
        await StageAsync(bound, source, target, transaction, fence, marker, run, token);
        var validations = new List<TableValidation>();
        foreach (var table in bound.Tables)
        {
            run.SetPhase(PipelinePhase.Validating, $"Comparing mapped rows for {table.Mapping.TargetName}.");
            validations.Add(await target.ValidateAsync(table, transaction, token));
        }

        await target.SaveValidationAsync(transaction, validations, token);
        await transaction.CommitAsync(token);
        run.SetState(await target.ReadStateAsync(null, forUpdate: false, token));
    }

    private static async Task<Position> ApplyLiveAsync(
        BoundPipeline bound, PostgresTarget target, CdcWindow window, Position checkpoint,
        PipelineRun run, bool stopForAction, CancellationToken token)
    {
        foreach (var changes in window.Transactions)
        {
            if (stopForAction && run.HasPending)
            {
                return checkpoint;
            }

            await target.AdvanceAsync(checkpoint, changes.Position, bound.Signature, bound, changes, token);
            checkpoint = changes.Position;
            run.SetApplied(checkpoint, changes.Changes);
        }

        if (window.Through.Lsn > checkpoint.Lsn && (!stopForAction || !run.HasPending))
        {
            await target.AdvanceAsync(checkpoint, window.Through, bound.Signature, bound, null, token);
            checkpoint = window.Through;
            run.SetApplied(checkpoint, []);
        }

        return checkpoint;
    }

    private async Task<BoundPipeline> BindRunningAsync(
        PipelineDefinition pipeline, SqlServerSource source, PostgresTarget target, string? signature, CancellationToken token)
    {
        try
        {
            var bound = await BindAsync(pipeline, source, target, null, token);
            return bound.RequireSignature(signature);
        }
        catch (ReplicationException exception) when (exception is not ReinitializationRequiredException)
        {
            throw new ReinitializationRequiredException(exception.Message);
        }
    }

    internal static async Task<BoundPipeline> BindAsync(PipelineDefinition pipeline, SqlServerSource source,
        PostgresTarget target, NpgsqlTransaction? transaction, CancellationToken token)
    {
        return await BindSchemaAsync(pipeline, await source.InspectAsync(token), target, transaction, token);
    }

    internal static async Task<BoundPipeline> BindSchemaAsync(PipelineDefinition pipeline, SourceSchema sourceSchema,
        PostgresTarget target, NpgsqlTransaction? transaction, CancellationToken token, bool createMissing = false)
    {
        CheckSource(sourceSchema);
        var tables = new BoundTable[pipeline.Tables.Length];
        for (var index = 0; index < pipeline.Tables.Length; index++)
        {
            var mapping = pipeline.Tables[index];
            var captured = sourceSchema.Tables.SingleOrDefault(table => table.CaptureInstance == mapping.CaptureInstance)
                ?? throw new ReplicationException($"Capture instance {mapping.CaptureInstance} is unavailable.");
            if (!captured.CommandIdAvailable || captured.KeyColumns == 0)
            {
                throw new ReplicationException($"{captured.DisplayName} needs CDC command IDs and a captured primary key.");
            }

            var sources = mapping.Columns.Select(column =>
                captured.Columns.SingleOrDefault(candidate => candidate.Name == column.Source)
                ?? throw new ReplicationException($"CDC does not expose column {column.Source} on {captured.DisplayName}.")
            ).ToArray();
            var keyIndexes = Enumerable.Range(0, sources.Length).Where(i => sources[i].KeyOrder > 0)
                .OrderBy(i => sources[i].KeyOrder).ToArray();
            if (keyIndexes.Length != captured.KeyColumns)
                throw new ReplicationException($"Map the complete source primary key to the primary key on {mapping.TargetName}.");

            // Only setup and a full snapshot may create tables. Replaying from
            // a checkpoint into an empty replacement would lose unchanged rows.
            if (createMissing)
            {
                await target.EnsureTableAsync(mapping, sources, keyIndexes,
                    transaction ?? throw new InvalidOperationException("Table creation requires a snapshot transaction."), token);
            }
            var destination = await target.InspectAsync(mapping, transaction, token);
            if (destination.Kind != "r" || destination.HasTriggers || destination.HasRules || destination.RowSecurity)
            {
                throw new ReplicationException($"{mapping.TargetName} must be an ordinary PostgreSQL table without active user triggers, rewrite rules, or row security.");
            }

            var columns = mapping.Columns.Select((column, ordinal) =>
            {
                var from = sources[ordinal];
                var to = destination.Columns.SingleOrDefault(candidate => candidate.Name == column.Target)
                    ?? throw new ReplicationException($"Column {column.Target} is missing on {mapping.TargetName}.");
                return new BoundColumn(from, to, ColumnTypes.Bind(from, to));
            }).ToArray();

            if (!destination.Key.ToHashSet(StringComparer.Ordinal)
                .SetEquals(keyIndexes.Select(ordinal => columns[ordinal].Target.Name)))
            {
                throw new ReplicationException($"Map the complete source primary key to the primary key on {mapping.TargetName}.");
            }

            var mappedColumns = columns.Select(column => column.Target.Name).ToHashSet(StringComparer.Ordinal);
            if (destination.Columns.Any(column => column.NotNull && !column.HasDefault && !mappedColumns.Contains(column.Name)))
            {
                throw new ReplicationException($"An unmapped required column on {mapping.TargetName} needs a default value.");
            }

            tables[index] = new BoundTable(index, captured, mapping, destination, columns, keyIndexes);
        }

        if (tables.Select(table => table.Source.SourceId).Distinct().Count() != tables.Length)
        {
            throw new ReplicationException("Select one capture instance per source table in a pipeline.");
        }

        var foreignKeys = await target.ReadForeignKeysAsync(tables, transaction, token);
        var insertOrder = InsertionOrder(tables, foreignKeys);
        var sourceSignature = SqlServerSource.Signature(sourceSchema, pipeline);
        string Binding(string sourceSignature)
        {
            var signature = BoundPipeline.Fingerprint(new
            {
                pipeline.Source, pipeline.Target, pipeline.Tables, sourceSignature,
                Targets = tables.Select(table => table.Target).ToArray(), foreignKeys
            });
            return pipeline.Distributor is null ? signature
                : BoundPipeline.Fingerprint(new { signature, pipeline.Distributor, pipeline.EffectiveStreamId });
        }
        var legacy = sourceSchema.Tables.Any(t => t.CaptureInstance == SqlServerSource.LegacyMarkerCapture)
            ? Binding(SqlServerSource.Signature(sourceSchema, pipeline, legacy: true)) : null;
        return new BoundPipeline(pipeline, tables, insertOrder, sourceSignature, Binding(sourceSignature), legacy);
    }

    internal static BoundTable[] InsertionOrder(BoundTable[] tables, TargetForeignKey[] foreignKeys)
    {
        var selected = tables.Select(table => table.Target.Oid).ToHashSet();
        if (foreignKeys.Any(key => selected.Contains(key.Parent)
            && (!selected.Contains(key.Child) || key.DeleteAction != "a" || key.UpdateAction != "a")))
        {
            throw new ReplicationException("References to replicated PostgreSQL tables must stay within the pipeline and use NO ACTION.");
        }

        var prerequisites = foreignKeys.Where(key => !key.Deferrable && key.Parent != key.Child && selected.Contains(key.Parent))
            .ToLookup(key => key.Child, key => key.Parent);
        var ordered = new List<BoundTable>();
        var inserted = new HashSet<uint>();
        var remaining = tables.ToList();
        while (remaining.Count > 0)
        {
            var next = remaining.FindIndex(table => prerequisites[table.Target.Oid].All(inserted.Contains));
            if (next < 0)
            {
                throw new ReplicationException("Make at least one foreign key in each destination dependency cycle DEFERRABLE.");
            }

            var table = remaining[next];
            ordered.Add(table);
            inserted.Add(table.Target.Oid);
            remaining.RemoveAt(next);
        }

        return ordered.ToArray();
    }

    private static void CheckSource(SourceSchema schema)
    {
        if (!schema.SnapshotEnabled)
        {
            throw new ReplicationException("This source must already support ALLOW_SNAPSHOT_ISOLATION. No source settings were changed.");
        }
    }

    private SqlServerSource Source(string endpoint) => new(connections, endpoint, settings.Value);
}
