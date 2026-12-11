using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Npgsql;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class SchemaModel(PipelineCatalog catalog, DatabaseConnections connections, PipelineWorker worker) : PageModel
{
    public PipelineDefinition Definition { get; private set; } = null!;
    public PipelineView Status { get; private set; } = null!;
    public string? ReadError { get; private set; }
    internal IReadOnlyList<SchemaObservation> History { get; private set; } = [];

    public async Task<IActionResult> OnGetAsync(Guid id, CancellationToken token)
    {
        if (catalog.Find(id) is not { Distributor: { } name } pipeline) return NotFound();
        Definition = pipeline;
        Status = worker.View(pipeline);
        try
        {
            await using var db = await connections.Distributor(name).OpenConnectionAsync(token);
            History = await SchemaReview.ReadAsync(db, pipeline.EffectiveStreamId, token);
        }
        catch (PostgresException error) when (error.SqlState is "42P01" or "3F000")
        {
            ReadError = "Schema history is unavailable until the capture worker initializes or upgrades this distributor.";
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ReadError = ReplicationErrors.Describe(error);
        }
        return Page();
    }
}
