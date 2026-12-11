using System.ComponentModel.DataAnnotations;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
[ResponseCache(NoStore = true, Location = ResponseCacheLocation.None)]
public sealed class ConnectionsModel(
    ControlPlane control, DatabaseConnections connections, PipelineCatalog catalog) : PageModel
{
    public bool Managed => control.IsManaged;
    public bool Editing { get; private set; }
    [BindProperty] public EndpointInput Input { get; set; } = new();
    [TempData] public string? Message { get; set; }

    public IEnumerable<EndpointRow> Rows =>
        RowsFor(EndpointKind.Source, connections.SourceNames, p => p.Source)
        .Concat(RowsFor(EndpointKind.Distributor, connections.DistributorNames, p => p.Distributor))
        .Concat(RowsFor(EndpointKind.Target, connections.TargetNames, p => p.Target));

    private IEnumerable<EndpointRow> RowsFor(EndpointKind kind, IEnumerable<string> names,
        Func<PipelineDefinition, string?> select) =>
        names.Order(StringComparer.OrdinalIgnoreCase).Select(name => new EndpointRow(kind, name,
            catalog.All.Count(p => string.Equals(select(p), name, StringComparison.OrdinalIgnoreCase))));

    public sealed record EndpointRow(EndpointKind Kind, string Name, int Uses);

    public IActionResult OnGet(EndpointKind kind = EndpointKind.Source, string? edit = null)
    {
        if (!Enum.IsDefined(kind) || (edit is not null && !Rows.Any(r => r.Kind == kind && r.Name == edit)))
            return NotFound();

        Editing = edit is not null;
        Input = new EndpointInput { Kind = kind, Name = edit ?? "" };
        return Page();
    }

    public async Task<IActionResult> OnPostAsync(string operation, bool replace, bool confirmed, CancellationToken token)
    {
        Editing = replace;
        if (!Enum.IsDefined(Input.Kind) || string.IsNullOrWhiteSpace(Input.Name) || !ModelState.IsValid)
        {
            ModelState.AddModelError("", "Choose a connection type and provide a valid name.");
            return Page();
        }

        try
        {
            var kind = Input.Kind;
            var name = Input.Name.Trim();
            if (!Managed && operation != "test-saved") return Forbid();
            switch (operation)
            {
                case "save":
                    await control.SaveEndpointAsync(kind, name, Input.BuildConnectionString(), replace, token);
                    Message = $"Tested and saved {name}.";
                    break;
                case "test":
                case "test-saved":
                    var database = await control.TestEndpointAsync(kind, name,
                        operation == "test" ? Input.BuildConnectionString() : null, token);
                    Message = $"Connected to {database} using {name}.";
                    if (operation == "test")
                    {
                        Message += " This test did not save anything. Re-enter credentials to save.";
                        return Page();
                    }
                    break;
                case "remove" when confirmed:
                    await control.RemoveEndpointAsync(kind, name, token);
                    Message = $"Removed {name}.";
                    break;
                case "remove":
                    ModelState.AddModelError("", "Confirm removal of the connection first.");
                    return Page();
                default:
                    return BadRequest();
            }

            return RedirectToPage();
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            ModelState.AddModelError("", ReplicationErrors.Describe(error));
            return Page();
        }
    }

    public sealed class EndpointInput
    {
        public EndpointKind Kind { get; set; }
        [Required, StringLength(100)] public string Name { get; set; } = "";
        public string? Host { get; set; }
        [Range(1, 65535)] public int? Port { get; set; }
        public string? Database { get; set; }
        public string? UserName { get; set; }
        [DataType(DataType.Password)] public string? Password { get; set; }
        [DataType(DataType.Password)] public string? Advanced { get; set; }

        internal string BuildConnectionString()
        {
            if (!string.IsNullOrWhiteSpace(Advanced)) return Advanced;
            if (string.IsNullOrWhiteSpace(Host) || string.IsNullOrWhiteSpace(Database))
                throw new ReplicationException("Provide the server and database, or enter a full connection string.");
            if (string.IsNullOrWhiteSpace(UserName) && !string.IsNullOrEmpty(Password))
                throw new ReplicationException("Provide the account name for this password.");

            if (Kind == EndpointKind.Source)
            {
                var source = new SqlConnectionStringBuilder
                {
                    DataSource = Port is null ? Host.Trim() : $"{Host.Trim()},{Port}",
                    InitialCatalog = Database.Trim(),
                    IntegratedSecurity = string.IsNullOrWhiteSpace(UserName),
                    Encrypt = SqlConnectionEncryptOption.Mandatory,
                    TrustServerCertificate = false
                };
                if (!source.IntegratedSecurity)
                {
                    source.UserID = UserName!.Trim();
                    source.Password = Password ?? "";
                }

                return source.ConnectionString;
            }

            var postgres = new NpgsqlConnectionStringBuilder
            {
                Host = Host.Trim(), Port = Port ?? 5432, Database = Database.Trim(), SslMode = SslMode.VerifyFull
            };
            if (!string.IsNullOrWhiteSpace(UserName)) postgres.Username = UserName.Trim();
            if (!string.IsNullOrEmpty(Password)) postgres.Password = Password;
            return postgres.ConnectionString;
        }
    }
}
