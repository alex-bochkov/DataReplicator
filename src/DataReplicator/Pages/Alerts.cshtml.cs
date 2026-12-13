using DataReplicator.Replication;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;

namespace DataReplicator.Pages;

[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class AlertsModel(ControlPlane control, PipelineWorker worker, AlertStore store) : PageModel
{
    [TempData] public string? Message { get; set; }
    [TempData] public string? Error { get; set; }
    public bool Managed => control.IsManaged;
    public bool Healthy => worker.MonitoringHealthy;
    public bool Email => control.Value.Notifications.EmailEnabled;
    public bool Webhook => control.Value.Notifications.WebhookEnabled;
    public string? ReadError { get; private set; }
    public IReadOnlyList<AlertIncident> Active { get; private set; } = [];
    public IReadOnlyList<AlertIncident> History { get; private set; } = [];

    public async Task OnGetAsync(CancellationToken token)
    {
        if (!Managed) return;
        try
        {
            var incidents = await store.ReadAsync(token);
            Active = incidents.Where(i => i.ClosedUtc is null)
                .OrderByDescending(i => i.Severity == "Critical").ThenByDescending(i => i.OpenedUtc).ToArray();
            History = incidents.Where(i => i.ClosedUtc is not null).OrderByDescending(i => i.ClosedUtc).ToArray();
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ReadError = ReplicationErrors.Describe(error);
        }
    }

    public async Task<IActionResult> OnGetStatusAsync(CancellationToken token)
    {
        await OnGetAsync(token);
        return Partial("_Alerts", this);
    }

    public async Task<IActionResult> OnPostAsync(Guid id, string operation, int? minutes, CancellationToken token)
    {
        if (!Managed) return Forbid();
        if (!ModelState.IsValid || id == Guid.Empty) return BadRequest();

        try
        {
            switch (operation)
            {
                case "acknowledge":
                    await store.AcknowledgeAsync(id, token);
                    Message = "Alert acknowledged. Escalation and recovery notifications remain active.";
                    break;
                case "snooze" when minutes is >= 0 and <= 1440:
                    await store.SnoozeAsync(id, minutes.Value, token);
                    Message = minutes == 0 ? "Notifications resumed." : $"Notifications snoozed for {minutes} minutes.";
                    break;
                default:
                    return BadRequest();
            }
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            Error = ReplicationErrors.Describe(error);
        }
        return RedirectToPage();
    }
}
