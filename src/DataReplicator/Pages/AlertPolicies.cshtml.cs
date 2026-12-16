using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
public sealed class AlertPoliciesModel(ControlPlane control) : PageModel
{
    [TempData] public string? Message { get; set; }
    [BindProperty] public AlertPolicy Policy { get; set; } = new();
    public bool Managed => control.IsManaged;

    public sealed record PolicyRow(string Key, Threshold Limits, string Label, string Hint,
        string Unit = "Seconds", int Maximum = 604800);

    public PolicyRow[] Rows =>
    [
        new(nameof(Policy.Application), Policy.Application, "Service heartbeat", "Time since an enabled node checked in."),
        new(nameof(Policy.Scheduler), Policy.Scheduler, "Scheduler heartbeat", "Time since the active scheduler last reported."),
        new(nameof(Policy.Worker), Policy.Worker, "Worker heartbeat", "Time a reader or apply worker is overdue."),
        new(nameof(Policy.NoProgress), Policy.NoProgress, "Stalled checkpoint", "Time without progress while work is pending."),
        new(nameof(Policy.Failure), Policy.Failure, "Worker or connection failure", "Time the error has persisted. A retry threshold can trigger an earlier alert."),
        new(nameof(Policy.Retries), Policy.Retries, "Consecutive retries", "Failed attempts in a row.", "Attempts", 1000),
        new(nameof(Policy.Pause), Policy.Pause, "Paused delivery", "Time a pipeline has been paused."),
        new(nameof(Policy.LongOperation), Policy.LongOperation, "Snapshot or validation", "Time without progress during a long operation."),
        new(nameof(Policy.CdcScan), Policy.CdcScan, "SQL Server CDC scan", "Time since the last observed scan activity."),
        new(nameof(Policy.CaptureLag), Policy.CaptureLag, "Capture lag", "SQL Server CDC latency or distributor lag."),
        new(nameof(Policy.TargetLag), Policy.TargetLag, "Target apply lag", "Time the target checkpoint trails its input."),
        new(nameof(Policy.EndToEndLag), Policy.EndToEndLag, "End-to-end lag", "Total delay from source to target."),
        new(nameof(Policy.Backlog), Policy.Backlog, "Backlog age", "Time with pending work."),
        new(nameof(Policy.Retention), Policy.Retention, "CDC retention margin", "History below the checkpoint, checked when capture is at least one minute behind."),
        new(nameof(Policy.Capacity), Policy.Capacity, "Distributor capacity", "Share of the stream's payload budget in use.", "Percent", 100),
        new(nameof(Policy.TimeToCapacity), Policy.TimeToCapacity, "Time to capacity", "Estimated time until net stream growth fills the payload budget. Lower is more urgent.")
    ];

    public void OnGet() => Policy = control.Value.Alerts;

    public async Task<IActionResult> OnPostAsync(CancellationToken token)
    {
        if (!Managed) return Forbid();
        if (!ModelState.IsValid) return Page();

        // A partial submission must not reset omitted thresholds to their defaults.
        if (!ModelState.ContainsKey("Policy.SustainSeconds") || !ModelState.ContainsKey("Policy.RecoverySeconds")
            || !ModelState.ContainsKey("Policy.ReminderMinutes")
            || Rows.Any(r => !ModelState.ContainsKey($"Policy.{r.Key}.Warning")
                          || !ModelState.ContainsKey($"Policy.{r.Key}.Critical")))
        {
            ModelState.AddModelError("", "Enter all thresholds and notification intervals.");
            return Page();
        }

        try
        {
            await control.SaveAlertsAsync(Policy, token);
            Message = "Alert policies saved.";
            return RedirectToPage();
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ModelState.AddModelError("", ReplicationErrors.Describe(error));
            return Page();
        }
    }
}
