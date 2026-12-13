using System.Threading.RateLimiting;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Extensions.Options;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authentication.Cookies;

var builder = WebApplication.CreateBuilder(args);
builder.Host.UseWindowsService();

// Keep bootstrap and cookie keys scoped to this service identity across upgrades.
var profile = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData, Environment.SpecialFolderOption.Create);
if (string.IsNullOrWhiteSpace(profile)) throw new InvalidOperationException("A persistent service profile is required.");
var storage = new NodeStorage(Path.Combine(profile, "DataReplicator"));
var keyDirectory = Directory.CreateDirectory(Path.Combine(storage.DirectoryPath, "keys"));
if (!OperatingSystem.IsWindows())
{
    File.SetUnixFileMode(storage.DirectoryPath, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
}
var protection = builder.Services.AddDataProtection().SetApplicationName("DataReplicator")
    .PersistKeysToFileSystem(keyDirectory);
if (OperatingSystem.IsWindows()) protection.ProtectKeysWithDpapi();

builder.Services.AddSingleton(storage);
builder.Services.AddOptions<ReplicationOptions>()
    .BindConfiguration("Replication")
    .Validate(ReplicationOptions.Valid, "Check replication intervals, window limits, and definition path.")
    .ValidateOnStart();
builder.Services.AddSingleton<ControlPlane>();
builder.Services.AddSingleton<IOptions<ReplicationOptions>>(services => services.GetRequiredService<ControlPlane>());
builder.Services.AddSingleton<PipelineCatalog>();
builder.Services.AddSingleton<DatabaseConnections>();
builder.Services.AddSingleton<ReplicationEngine>();
builder.Services.AddSingleton<CdcHealthMonitor>();
builder.Services.AddSingleton<NotificationSender>();
builder.Services.AddSingleton<AlertStore>();
builder.Services.AddSingleton<PipelineWorker>();
builder.Services.AddHostedService(services => services.GetRequiredService<PipelineWorker>());
builder.Services.AddHostedService<AlertMonitor>();
builder.Services.AddHostedService<NotificationDispatcher>();
builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme)
    .AddCookie(options =>
    {
        options.LoginPath = "/Login";
        options.Cookie.Name = "DataReplicator.Operator";
        options.Events.OnRedirectToAccessDenied = context =>
        {
            context.Response.StatusCode = StatusCodes.Status403Forbidden;
            return Task.CompletedTask;
        };
        options.Events.OnValidatePrincipal = context =>
        {
            var control = context.HttpContext.RequestServices.GetRequiredService<ControlPlane>();
            if (!control.Ready || context.Principal?.FindFirst("node")?.Value != control.NodeId.ToString("N"))
                context.RejectPrincipal();
            return Task.CompletedTask;
        };
        options.Cookie.SecurePolicy = CookieSecurePolicy.SameAsRequest;
        options.Cookie.SameSite = SameSiteMode.Strict;
        options.ExpireTimeSpan = TimeSpan.FromHours(8);
    });
builder.Services.AddAuthorization(options =>
    options.AddPolicy("Administration", policy => policy.RequireRole("Admin")));
builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.AddPolicy("login", context =>
    {
        var request = context.Request;
        if (!HttpMethods.IsPost(request.Method)
            || (request.Path.Equals("/Login", StringComparison.OrdinalIgnoreCase) && request.Query["handler"] == "SignOut"))
            return RateLimitPartition.GetNoLimiter("read");
        return RateLimitPartition.GetFixedWindowLimiter(
            context.Connection.RemoteIpAddress?.ToString() ?? "local",
            _ => new FixedWindowRateLimiterOptions { PermitLimit = 10, Window = TimeSpan.FromMinutes(1) });
    });
});
builder.Services.AddRazorPages(options =>
{
    options.Conventions.AuthorizeFolder("/");
    foreach (var page in new[] { "/Setup", "/Connections", "/Settings", "/Cluster", "/AlertPolicies", "/Notifications" })
        options.Conventions.AuthorizePage(page, "Administration");
});

var app = builder.Build();

app.UseExceptionHandler("/Error");
app.UseStaticFiles();
app.UseRouting();
app.UseRateLimiter();
app.UseAuthentication();
app.UseAuthorization();
app.MapGet("/health/live", () => Results.Ok());
app.MapGet("/health/ready", (ControlPlane control, PipelineWorker worker) =>
    control.Ready && worker.IsHealthy ? Results.Ok() : Results.StatusCode(503));
app.MapGet("/health/replication", (ControlPlane control, PipelineWorker worker) =>
    control.Ready && worker.ReplicationHealthy ? Results.Ok() : Results.StatusCode(503));
app.MapRazorPages();
app.Run();
