using System.ComponentModel.DataAnnotations;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.Extensions.Options;

namespace DataReplicator.Pages;

[AllowAnonymous]
[EnableRateLimiting("login")]
public sealed class LoginModel(IOptions<ReplicationOptions> options) : PageModel
{
    [BindProperty, Required, StringLength(512)]
    public string Password { get; set; } = "";

    [BindProperty(SupportsGet = true)]
    public string? ReturnUrl { get; set; }

    public bool Configured => options.Value.OperatorPassword is { Length: >= 16 and <= 512 };

    public async Task<IActionResult> OnPostAsync()
    {
        if (!Configured || !ModelState.IsValid)
        {
            return Page();
        }

        var expected = SHA256.HashData(Encoding.UTF8.GetBytes(options.Value.OperatorPassword!));
        var actual = SHA256.HashData(Encoding.UTF8.GetBytes(Password));
        if (!CryptographicOperations.FixedTimeEquals(actual, expected))
        {
            ModelState.AddModelError("", "The operator password did not match.");
            return Page();
        }

        var identity = new ClaimsIdentity([new Claim(ClaimTypes.Name, "Operator")], CookieAuthenticationDefaults.AuthenticationScheme);
        await HttpContext.SignInAsync(CookieAuthenticationDefaults.AuthenticationScheme, new ClaimsPrincipal(identity));
        return Url.IsLocalUrl(ReturnUrl) ? LocalRedirect(ReturnUrl) : RedirectToPage("/Index");
    }

    public async Task<IActionResult> OnPostSignOutAsync()
    {
        await HttpContext.SignOutAsync(CookieAuthenticationDefaults.AuthenticationScheme);
        return RedirectToPage("/Login");
    }
}
