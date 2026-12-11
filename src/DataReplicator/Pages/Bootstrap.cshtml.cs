using System.ComponentModel.DataAnnotations;
using System.Net;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.AspNetCore.RateLimiting;
using Npgsql;

namespace DataReplicator.Pages;

[AllowAnonymous]
[EnableRateLimiting("login")]
[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class BootstrapModel(ControlPlane control) : PageModel
{
    [BindProperty(SupportsGet = true)] public bool Recover { get; set; }
    [BindProperty] public bool Join { get; set; }
    [BindProperty] public string? Host { get; set; }
    [BindProperty, Range(1, 65535)] public int Port { get; set; } = 5432;
    [BindProperty] public string? Database { get; set; }
    [BindProperty] public string? UserName { get; set; }
    [BindProperty] public string? DatabasePassword { get; set; }
    [BindProperty] public string? Advanced { get; set; }
    [BindProperty, Required, StringLength(512, MinimumLength = 16)] public string AdminPassword { get; set; } = "";
    [BindProperty, Compare(nameof(AdminPassword))] public string ConfirmPassword { get; set; } = "";
    [BindProperty, StringLength(512, MinimumLength = 16)] public string? OperatorPassword { get; set; }

    // The first run has no existing administrator. Only the local service listener may claim it.
    private bool Available => (Recover ? control.IsManaged : control.NeedsSetup)
        && HttpContext.Connection.RemoteIpAddress is { } peer && IPAddress.IsLoopback(peer)
        && (Request.Host.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
            || (IPAddress.TryParse(Request.Host.Host, out var host) && IPAddress.IsLoopback(host)))
        && !Request.Headers.ContainsKey("Forwarded") && !Request.Headers.ContainsKey("X-Forwarded-For");

    public IActionResult OnGet() => Available ? Page() : NotFound();

    public async Task<IActionResult> OnPostAsync(CancellationToken token)
    {
        if (!Available) return NotFound();
        if (!ModelState.IsValid) return Page();
        try
        {
            var connection = Advanced;
            if (string.IsNullOrWhiteSpace(connection))
            {
                if (string.IsNullOrWhiteSpace(Host) || string.IsNullOrWhiteSpace(Database) || string.IsNullOrWhiteSpace(UserName))
                    throw new ReplicationException("Enter a host, control database and username, or provide a complete connection string.");
                var builder = new NpgsqlConnectionStringBuilder
                {
                    Host = Host.Trim(), Port = Port, Database = Database.Trim(), Username = UserName.Trim(),
                    SslMode = SslMode.VerifyFull
                };
                if (!string.IsNullOrEmpty(DatabasePassword)) builder.Password = DatabasePassword;
                connection = builder.ConnectionString;
            }
            if (Recover) await control.RecoverAsync(connection, AdminPassword, token);
            else await control.InitializeAsync(connection, AdminPassword, Join ? null : OperatorPassword, Join, token);
            return RedirectToPage("/Login");
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ModelState.AddModelError("", error is PostgresException { SqlState: "42P07" }
                ? "This database already has a catalog. Choose Join and enter its administrator password."
                : ReplicationErrors.Describe(error));
            return Page();
        }
    }
}
