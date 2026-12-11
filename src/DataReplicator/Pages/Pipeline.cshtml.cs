using DataReplicator.Replication;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;

namespace DataReplicator.Pages;

public sealed class PipelineModel(PipelineCatalog catalog, PipelineWorker worker) : PageModel
{
    public PipelineDefinition Definition { get; private set; } = null!;
    public PipelineView Status { get; private set; } = null!;

    [TempData]
    public string? RequestMessage { get; set; }

    public IActionResult OnGet(Guid id) => Load(id) ? Page() : NotFound();

    public IActionResult OnGetStatus(Guid id) => Load(id)
        ? Partial("_PipelineStatus", new DashboardRow(Definition, Status))
        : NotFound();

    public IActionResult OnPost(Guid id, PipelineAction action, bool confirmed)
    {
        if (!Load(id))
        {
            return NotFound();
        }

        RequestMessage = action switch
        {
            PipelineAction.Initialize or PipelineAction.Validate when !confirmed =>
                "Confirm the source write barrier before starting the operation.",
            PipelineAction.Validate when Status.Checkpoint is null || Status.Paused
                || Status.Phase == PipelinePhase.ReinitializationRequired =>
                "Validation requires an initialized, running pipeline.",
            _ => worker.Queue(Definition, action) ? "Action queued." : "The pipeline is already handling an action."
        };

        return RedirectToPage(new { id });
    }

    private bool Load(Guid id)
    {
        if (catalog.Find(id) is not { } pipeline)
        {
            return false;
        }

        Definition = pipeline;
        Status = worker.View(pipeline);
        return true;
    }
}
