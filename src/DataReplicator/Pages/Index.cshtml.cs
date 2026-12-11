using DataReplicator.Replication;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;

namespace DataReplicator.Pages;

public sealed record DashboardRow(PipelineDefinition Pipeline, PipelineView Status);

public sealed class IndexModel(PipelineCatalog catalog, PipelineWorker worker) : PageModel
{
    public DashboardRow[] Pipelines => catalog.All.OrderBy(definition => definition.Name, StringComparer.OrdinalIgnoreCase)
        .Select(definition => new DashboardRow(definition, worker.View(definition))).ToArray();

    public IActionResult OnGetStatus() => Partial("_DashboardRows", Pipelines);
}
