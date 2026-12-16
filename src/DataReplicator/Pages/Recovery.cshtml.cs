using System.Security.Cryptography;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Npgsql;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class RecoveryModel(PipelineCatalog catalog, PipelineWorker worker, ControlPlane control,
    ReplicationEngine engine, IDataProtectionProvider protection) : PageModel
{
    private readonly ITimeLimitedDataProtector tickets = protection.CreateProtector("DataReplicator.Recovery.v1")
        .ToTimeLimitedDataProtector();

    public PipelineDefinition Definition { get; private set; } = null!;
    public PipelineView Status { get; private set; } = null!;
    public string? Error { get; private set; }
    public string? Ticket { get; private set; }
    internal RecoveryReview? Review { get; private set; }
    [TempData] public string? Message { get; set; }

    public string Subscriber(Guid id) => catalog.Find(id)?.Name ?? id.ToString();

    public async Task<IActionResult> OnGetAsync(Guid id, CancellationToken token)
    {
        if (catalog.Find(id) is not { } pipeline) return NotFound();
        Definition = pipeline;
        Status = worker.View(pipeline);
        try
        {
            var revision = control.MonitoringSettings.Revision;
            Review = await engine.ReviewRecoveryAsync(pipeline, token);
            if (Review.Step != RecoveryStep.Blocked && !Status.IsBusy && worker.IsHealthy
                && control.AllowWork && (Review.Step != RecoveryStep.Repair || control.IsManaged))
                Ticket = tickets.Protect(Review.Fingerprint(revision), TimeSpan.FromMinutes(10));
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            Error = Describe(error);
        }
        return Page();
    }

    public async Task<IActionResult> OnPostAsync(Guid id, string? ticket, bool confirmed, string? name, CancellationToken token)
    {
        if (!ModelState.IsValid || !confirmed || string.IsNullOrEmpty(ticket) || ticket.Length > 2048) return BadRequest();
        try
        {
            var proof = tickets.Unprotect(ticket);
            await catalog.RefreshAsync(token);
            if (catalog.Find(id) is not { } pipeline) return NotFound();
            var revision = control.MonitoringSettings.Revision;
            var review = await engine.ReviewRecoveryAsync(pipeline, token);
            if (proof != review.Fingerprint(revision) || review.Step == RecoveryStep.Blocked
                || revision != control.MonitoringSettings.Revision || !worker.IsHealthy
                || worker.View(pipeline).IsBusy || !control.AllowWork)
                Message = "The plan or worker state changed. Review the live checkpoints again.";
            else if (review.RequiresName && !string.Equals(name, pipeline.Name, StringComparison.Ordinal))
                Message = "Enter the exact pipeline name to confirm this operation.";
            else if (review.Step == RecoveryStep.Repair)
            {
                await AuditRepairRequestAsync(review, revision, token);
                await engine.RepairCheckpointAsync(review, token);
                Message = "Acknowledgement verified against the restored checkpoint. Delivery remains paused. Confirm the new positions before resuming.";
            }
            else
            {
                var action = review.Step switch
                {
                    RecoveryStep.Resume => PipelineAction.Resume,
                    RecoveryStep.Pause => PipelineAction.Pause,
                    RecoveryStep.Replace => PipelineAction.Initialize,
                    RecoveryStep.Validate => PipelineAction.Validate,
                    _ => throw new ReplicationException("No action is available.")
                };
                Message = await worker.QueueAsync(pipeline, action, token)
                    ? $"{action} requested. Wait for the worker to finish and refresh this review."
                    : "No action was queued. Check for an outstanding request and review the current state.";
            }
        }
        catch (CryptographicException)
        {
            Message = "Confirmation expired or is invalid. Review the current plan again.";
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            Message = Describe(error) + " Verify the result before retrying.";
        }
        return RedirectToPage(new { id });
    }

    private static string Describe(Exception error) => error switch
    {
        PostgresException { SqlState: "42P01" or "3F000" } =>
            "Replication metadata is missing. Check the target and distributor endpoints and restore metadata with the corresponding data.",
        OperationCanceledException => "Recovery checks exceeded the time limit.",
        _ => ReplicationErrors.Describe(error)
    };

    private async Task AuditRepairRequestAsync(RecoveryReview review, long revision, CancellationToken token)
    {
        // A committed request records intent, including an interrupted repair. The actual
        // outcome is always read back from the target and distributor on the next review.
        await using var db = await control.OpenControlConnectionAsync(token);
        await using var tx = await db.BeginTransactionAsync(token);
        await using var durable = new NpgsqlCommand("SET LOCAL synchronous_commit = on", db, tx);
        await durable.ExecuteNonQueryAsync(token);
        await using var command = new NpgsqlCommand("""
            INSERT INTO data_replicator_control.audit(node_id,revision,operation)
            SELECT $1, revision, $2 FROM data_replicator_control.catalog
            WHERE singleton AND revision=$3 AND EXISTS (
                SELECT FROM data_replicator_control.runtime WHERE pipeline_id=$4 AND action IS NULL AND NOT dispatched)
            """, db, tx);
        command.Parameters.AddWithValue(control.NodeId);
        command.Parameters.AddWithValue($"Request checkpoint repair on {review.Definition.Id} from {review.Stream!.Acknowledged} to {review.Target.Checkpoint!.Lsn}");
        command.Parameters.AddWithValue(revision);
        command.Parameters.AddWithValue(review.Definition.Id);
        if (await command.ExecuteNonQueryAsync(token) != 1)
            throw new ReplicationException("Recovery could not start. Verify the catalog and pending actions.");
        await tx.CommitAsync(token);
    }
}
