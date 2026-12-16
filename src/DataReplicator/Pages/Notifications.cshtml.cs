using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class NotificationsModel(ControlPlane control, NotificationSender sender) : PageModel
{
    public bool Managed => control.IsManaged;
    public bool EmailEnabled => control.Value.Notifications.EmailEnabled;
    public bool WebhookEnabled => control.Value.Notifications.WebhookEnabled;
    public bool HasPassword => !string.IsNullOrEmpty(control.Value.Notifications.SmtpPassword);
    public bool HasToken => !string.IsNullOrEmpty(control.Value.Notifications.WebhookToken);
    [BindProperty] public NotificationSettings Input { get; set; } = new();
    [TempData] public string? Message { get; set; }

    public void OnGet() => Input = control.Value.Notifications with
    {
        SmtpPassword = null, WebhookUrl = null, WebhookToken = null
    };

    public async Task<IActionResult> OnPostAsync(CancellationToken token)
    {
        if (!Managed) return Forbid();
        if (!ModelState.IsValid) return Page();
        try
        {
            await control.SaveNotificationsAsync(Input, token);
            Message = "Notification settings saved.";
            return RedirectToPage();
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ModelState.AddModelError("", ReplicationErrors.Describe(error));
            return Page();
        }
    }

    public async Task<IActionResult> OnPostTestAsync(string channel, CancellationToken token)
    {
        if (!Managed) return Forbid();
        if (channel is not ("Email" or "Webhook")) return BadRequest();
        try
        {
            await control.RefreshAsync(token);
            var test = new NotificationMessage(Guid.NewGuid(), Guid.NewGuid(), "DataReplicator", "Channel test",
                "Info", "Test", "An administrator requested a test notification. No incident was opened.", DateTime.UtcNow);
            await sender.SendAsync(control.Value.Notifications, channel, test, token);
            Message = $"{channel} test accepted by the destination.";
            return RedirectToPage();
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            OnGet();
            ModelState.AddModelError("", ReplicationErrors.Describe(error));
            return Page();
        }
    }
}
