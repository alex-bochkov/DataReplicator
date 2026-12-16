using DataReplicator.Replication;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;

namespace DataReplicator.Pages;

[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class ReconciliationModel(PipelineCatalog catalog, PipelineWorker worker,
    DatabaseConnections connections, IOptions<ReplicationOptions> options) : PageModel
{
    public int Interval => options.Value.ReconciliationMinutes;
    public int Rows => options.Value.ReconciliationRows;
    public IEnumerable<(PipelineDefinition Pipeline, PipelineView View)> Pipelines =>
        catalog.All.OrderBy(p => p.Name).Select(p => (p, worker.View(p)));
    public PipelineDefinition? Selected { get; private set; }
    public string[] Open { get; private set; } = [];
    public ReconciliationResult[] History { get; private set; } = [];
    public string? Error { get; private set; }

    public async Task<IActionResult> OnGetAsync(Guid? id, CancellationToken token)
    {
        if (id is null) return Page();
        Selected = catalog.Find(id.Value);
        if (Selected is null) return NotFound();
        try
        {
            await using var db = await connections.Target(Selected.Target).OpenConnectionAsync(token);
            (Open, History) = await ReconciliationStore.HistoryAsync(db, Selected.Id, token);
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            Error = ReplicationErrors.Describe(error);
        }
        return Page();
    }
}
