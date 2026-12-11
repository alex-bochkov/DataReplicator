using System.Threading.RateLimiting;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authentication.Cookies;

var builder = WebApplication.CreateBuilder(args);
builder.Host.UseWindowsService();

builder.Services.AddOptions<ReplicationOptions>()
    .BindConfiguration("Replication")
    .Validate(options => options.PollSeconds is >= 1 and <= 300
        && options.CommandTimeoutSeconds is >= 5 and <= 3600
        && options.MarkerTimeoutSeconds is >= 5 and <= 3600
        && options.WindowTransactions is >= 1 and <= 1000
        && options.WindowRows is >= 2 and <= 1_000_000
        && options.WindowMiB is >= 1 and <= 512
        && !string.IsNullOrWhiteSpace(options.DefinitionFile),
        "Check the replication intervals, window limits, and definition path.")
    .ValidateOnStart();
builder.Services.AddSingleton<PipelineCatalog>();
builder.Services.AddSingleton<DatabaseConnections>();
builder.Services.AddSingleton<ReplicationEngine>();
builder.Services.AddSingleton<PipelineWorker>();
builder.Services.AddHostedService(services => services.GetRequiredService<PipelineWorker>());
builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme)
    .AddCookie(options =>
    {
        options.LoginPath = "/Login";
        options.Cookie.Name = "DataReplicator.Operator";
        options.Cookie.SecurePolicy = CookieSecurePolicy.SameAsRequest;
        options.Cookie.SameSite = SameSiteMode.Strict;
        options.ExpireTimeSpan = TimeSpan.FromHours(8);
    });
builder.Services.AddAuthorization();
builder.Services.AddRateLimiter(options => options.AddPolicy("login", context =>
    RateLimitPartition.GetFixedWindowLimiter(
        context.Connection.RemoteIpAddress?.ToString() ?? "local",
        _ => new FixedWindowRateLimiterOptions { PermitLimit = 10, Window = TimeSpan.FromMinutes(1) })));
builder.Services.AddRazorPages(options => options.Conventions.AuthorizeFolder("/"));

var app = builder.Build();

app.UseExceptionHandler("/Error");
app.UseStaticFiles();
app.UseRouting();
app.UseRateLimiter();
app.UseAuthentication();
app.UseAuthorization();
app.MapRazorPages();
app.Run();
