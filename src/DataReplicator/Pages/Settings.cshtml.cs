using System.ComponentModel.DataAnnotations;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Extensions.Options;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
public sealed class SettingsModel(ControlPlane control, IOptions<ReplicationOptions> options) : PageModel
{
    public bool Managed => control.IsManaged;
    [TempData] public string? Message { get; set; }
    [BindProperty, Range(0, 1440)] public int ReconciliationMinutes { get; set; }
    [BindProperty, Range(1, 100000)] public int ReconciliationRows { get; set; } = 500;
    [BindProperty, Range(1, 300)] public int PollSeconds { get; set; }
    [BindProperty, Range(5, 3600)] public int CommandTimeoutSeconds { get; set; }
    [BindProperty, Range(5, 3600)] public int MarkerTimeoutSeconds { get; set; }
    [BindProperty, Range(1, 1000)] public int WindowTransactions { get; set; }
    [BindProperty, Range(2, 1000000)] public int WindowRows { get; set; }
    [BindProperty, Range(1, 512)] public int WindowMiB { get; set; }
    [BindProperty, Range(0, 8760)] public int RetentionHours { get; set; }
    [BindProperty, Range(1, 1048576)] public int DistributorLimitMiB { get; set; }

    public void OnGet()
    {
        var active = options.Value;
        ReconciliationMinutes = active.ReconciliationMinutes;
        ReconciliationRows = active.ReconciliationRows;
        PollSeconds = active.PollSeconds;
        CommandTimeoutSeconds = active.CommandTimeoutSeconds;
        MarkerTimeoutSeconds = active.MarkerTimeoutSeconds;
        WindowTransactions = active.WindowTransactions;
        WindowRows = active.WindowRows;
        WindowMiB = active.WindowMiB;
        RetentionHours = active.RetentionHours;
        DistributorLimitMiB = active.DistributorLimitMiB;
    }

    public async Task<IActionResult> OnPostAsync(CancellationToken token)
    {
        if (!Managed) return Forbid();
        if (!ModelState.IsValid) return Page();
        try
        {
            await control.SaveSettingsAsync(new ReplicationOptions
            {
                ReconciliationMinutes = ReconciliationMinutes,
                ReconciliationRows = ReconciliationRows,
                PollSeconds = PollSeconds,
                CommandTimeoutSeconds = CommandTimeoutSeconds,
                MarkerTimeoutSeconds = MarkerTimeoutSeconds,
                WindowTransactions = WindowTransactions,
                WindowRows = WindowRows,
                WindowMiB = WindowMiB,
                RetentionHours = RetentionHours,
                DistributorLimitMiB = DistributorLimitMiB
            }, token);
            Message = "Replication settings saved.";
            return RedirectToPage();
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ModelState.AddModelError("", ReplicationErrors.Describe(error));
            return Page();
        }
    }
}
