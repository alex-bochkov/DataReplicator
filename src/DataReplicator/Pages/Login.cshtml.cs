using System.ComponentModel.DataAnnotations;
using System.Security.Claims;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.AspNetCore.RateLimiting;

namespace DataReplicator.Pages;

[AllowAnonymous]
[EnableRateLimiting("login")]
[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class LoginModel(ControlPlane control) : PageModel
{
    [BindProperty, Required, StringLength(512)]
    public string Password { get; set; } = "";

    [BindProperty(SupportsGet = true)]
    public string? ReturnUrl { get; set; }

    public bool Configured => control.Ready;
    public bool Managed => control.IsManaged;

    public IActionResult OnGet() => control.NeedsSetup ? RedirectToPage("/Bootstrap") : Page();

    public async Task<IActionResult> OnPostAsync()
    {
        if (!Configured || !ModelState.IsValid)
        {
            return Page();
        }

        if (control.Authenticate(Password) is not { } role)
        {
            ModelState.AddModelError("", "The password did not match.");
            return Page();
        }

        var identity = new ClaimsIdentity([
            new Claim(ClaimTypes.Name, role), new Claim(ClaimTypes.Role, role), new Claim("node", control.NodeId.ToString("N"))
        ], CookieAuthenticationDefaults.AuthenticationScheme);
        await HttpContext.SignInAsync(CookieAuthenticationDefaults.AuthenticationScheme, new ClaimsPrincipal(identity));
        return Url.IsLocalUrl(ReturnUrl) ? LocalRedirect(ReturnUrl) : RedirectToPage("/Index");
    }

    public async Task<IActionResult> OnPostSignOutAsync()
    {
        await HttpContext.SignOutAsync(CookieAuthenticationDefaults.AuthenticationScheme);
        return RedirectToPage("/Login");
    }
}
