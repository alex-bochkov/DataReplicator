using System.ComponentModel.DataAnnotations;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;

namespace DataReplicator.Pages;

[Authorize(Roles = "Admin")]
[RequestFormLimits(ValueCountLimit = 8192)]
public sealed class SetupModel(
    DatabaseConnections connections, ReplicationEngine engine, PipelineCatalog catalog, ControlPlane control) : PageModel
{
    [BindProperty(SupportsGet = true)]
    public string Source { get; set; } = "";

    [BindProperty(SupportsGet = true)]
    public string Target { get; set; } = "";

    [BindProperty(SupportsGet = true)]
    public string? Route { get; set; }

    [BindProperty, Required, StringLength(100)]
    public string Name { get; set; } = "";

    [BindProperty]
    public List<TableInput> Tables { get; set; } = [];

    public IReadOnlyCollection<string> Sources => connections.SourceNames;
    public IReadOnlyCollection<string> Distributors => connections.DistributorNames;
    public IReadOnlyCollection<string> Targets => connections.TargetNames;
    public IEnumerable<PipelineDefinition> Streams => catalog.All
        .Where(p => p.Distributor is not null)
        .DistinctBy(p => p.EffectiveStreamId)
        .OrderBy(p => p.Name);
    public IReadOnlyList<SourceTable> Catalog { get; private set; } = [];
    public string? TargetDatabase { get; private set; }
    public string? Distributor { get; private set; }
    public PipelineDefinition? Shared { get; private set; }

    public async Task OnGetAsync(CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(Source) || string.IsNullOrWhiteSpace(Target))
        {
            if (Route is null && Distributors.Count == 1)
                Route = "new:" + Distributors.Single();
            return;
        }
        if (!await DiscoverAsync(token)) return;

        Tables = Shared is { } shared
            ? shared.Tables.Select(mapping => new TableInput
            {
                Selected = true,
                Capture = mapping.CaptureInstance,
                Schema = mapping.TargetSchema,
                Table = mapping.TargetTable,
                Columns = string.Join('\n', mapping.Columns.Select(column => $"{column.Source}={column.Target}"))
            }).ToList()
            : Catalog.Select(table => new TableInput
            {
                Capture = table.CaptureInstance,
                Schema = "public",
                Table = table.Name.ToLowerInvariant(),
                Columns = string.Join('\n', table.Columns.Where(column => !column.Computed)
                    .Select(column => $"{column.Name}={column.Name.ToLowerInvariant()}"))
            }).ToList();
    }

    public async Task<IActionResult> OnPostAsync(CancellationToken token)
    {
        if (!await DiscoverAsync(token) || !ModelState.IsValid) return Page();

        try
        {
            var definition = new PipelineDefinition(Guid.NewGuid(), Name.Trim(), Source, Target,
                Tables.Where(table => table.Selected).Select(Parse).ToArray(),
                Distributor, Shared?.EffectiveStreamId);
            await engine.CheckDefinitionAsync(definition, token);
            await catalog.AddAsync(definition, token);
            return RedirectToPage("/Pipeline", new { id = definition.Id });
        }
        catch (Exception exception) when (!token.IsCancellationRequested)
        {
            ModelState.AddModelError("", ReplicationErrors.Describe(exception));
            return Page();
        }
    }

    private async Task<bool> DiscoverAsync(CancellationToken token)
    {
        try
        {
            (Distributor, Shared) = ResolveRoute(Route, Source, Distributors, catalog.Find);
            if (Distributor is not null)
                await control.TestEndpointAsync(EndpointKind.Distributor, Distributor, null, token);
            Catalog = await engine.DiscoverAsync(Source, token);
            TargetDatabase = await engine.TestTargetAsync(Target, token);
            return true;
        }
        catch (Exception exception) when (!token.IsCancellationRequested)
        {
            ModelState.AddModelError("", ReplicationErrors.Describe(exception));
            return false;
        }
    }

    internal static (string? Distributor, PipelineDefinition? Shared) ResolveRoute(
        string? route, string source, IReadOnlyCollection<string> distributors, Func<Guid, PipelineDefinition?> find)
    {
        if (route == "direct") return (null, null);
        if (route?.StartsWith("new:", StringComparison.Ordinal) == true && distributors.Contains(route[4..]))
            return (route[4..], null);

        if (route?.StartsWith("share:", StringComparison.Ordinal) == true
            && Guid.TryParse(route[6..], out var id) && find(id) is { Distributor: not null } existing
            && distributors.Contains(existing.Distributor))
        {
            if (existing.Source != source)
                throw new ReplicationException("Select the source used by the existing stream.");
            return (existing.Distributor, existing);
        }

        throw new ReplicationException("Choose a distributor, a shared stream, or direct delivery.");
    }

    private static TableMapping Parse(TableInput input)
    {
        var columns = new List<ColumnMapping>();
        foreach (var line in input.Columns.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var pair = line.Split('=', 2, StringSplitOptions.TrimEntries);
            if (pair.Length != 2 || pair.Any(string.IsNullOrWhiteSpace))
            {
                throw new ReplicationException($"Use one source=destination column mapping per line for {input.Capture}.");
            }
            columns.Add(new ColumnMapping(pair[0], pair[1]));
        }

        return new TableMapping(input.Capture, input.Schema.Trim(), input.Table.Trim(), columns.ToArray());
    }

    public sealed class TableInput
    {
        public bool Selected { get; set; }
        public string Capture { get; set; } = "";
        public string Schema { get; set; } = "";
        public string Table { get; set; } = "";
        public string Columns { get; set; } = "";
    }
}
