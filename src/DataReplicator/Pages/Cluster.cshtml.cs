using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class ClusterModel(ControlPlane control, PipelineWorker worker) : PageModel
{
    [TempData] public string? Message { get; set; }
    [TempData] public string? Error { get; set; }
    public bool Managed => control.IsManaged;
    public Guid LocalId => control.NodeId;
    public bool Leader => worker.IsLeader;
    public bool Healthy => worker.IsHealthy;
    public IReadOnlyList<ClusterNode> Nodes { get; private set; } = [];
    public string? ReadError { get; private set; }

    public async Task OnGetAsync(CancellationToken token)
    {
        if (!Managed) return;
        try
        {
            Nodes = await control.NodesAsync(token);
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ReadError = ReplicationErrors.Describe(error);
        }
    }

    public async Task<IActionResult> OnGetStatusAsync(CancellationToken token)
    {
        await OnGetAsync(token);
        return Partial("_Nodes", this);
    }

    public async Task<IActionResult> OnPostAsync(Guid id, bool? enabled, bool confirmed, CancellationToken token)
    {
        if (!Managed) return Forbid();
        if (!ModelState.IsValid || id == Guid.Empty || enabled is null) return BadRequest();
        if (!confirmed)
        {
            Error = "Confirm the change to worker participation.";
            return RedirectToPage();
        }

        try
        {
            await control.SetNodeEnabledAsync(id, enabled.Value, token);
            Message = enabled.Value ? "Worker participation enabled." : "Worker participation disabled.";
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            Error = ReplicationErrors.Describe(error);
        }
        return RedirectToPage();
    }
}
