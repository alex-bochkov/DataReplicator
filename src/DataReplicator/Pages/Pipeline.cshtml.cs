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

    public async Task<IActionResult> OnPostAsync(Guid id, PipelineAction? action, bool confirmed, CancellationToken token)
    {
        if (!ModelState.IsValid || action is null || !Enum.IsDefined(action.Value))
            return BadRequest();
        if (action == PipelineAction.Initialize && !User.IsInRole("Admin"))
            return Forbid();

        if (!Load(id))
        {
            return NotFound();
        }

        RequestMessage = action switch
        {
            PipelineAction.Initialize or PipelineAction.Validate when !confirmed =>
                "Confirm the snapshot or row comparison before starting the operation.",
            PipelineAction.Validate when Status.Checkpoint is null || Status.Paused
                || Status.Phase == PipelinePhase.ReinitializationRequired =>
                "Validation requires an initialized, running pipeline.",
            _ => await QueueAsync(action.Value, token)
        };

        return RedirectToPage(new { id });
    }

    private async Task<string> QueueAsync(PipelineAction action, CancellationToken token)
    {
        try
        {
            return await worker.QueueAsync(Definition, action, token)
                ? "Action queued." : "The pipeline could not accept this action. Check its status and try again.";
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            return ReplicationErrors.Describe(error);
        }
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
