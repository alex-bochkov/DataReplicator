using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Replication;

public sealed class ReplicationOptions
{
    public string DefinitionFile { get; init; } = "data/pipelines.json";
    public string? OperatorPassword { get; init; }
    public Dictionary<string, string> Sources { get; init; } = new();
    public Dictionary<string, string> Targets { get; init; } = new();
    public int PollSeconds { get; init; } = 2;
    public int CommandTimeoutSeconds { get; init; } = 120;
    public int MarkerTimeoutSeconds { get; init; } = 120;
    public int WindowTransactions { get; init; } = 64;
    public int WindowRows { get; init; } = 25000;
    public int WindowMiB { get; init; } = 64;
}

public sealed record ColumnMapping(string Source, string Target);

public sealed record TableMapping(
    string CaptureInstance, string TargetSchema, string TargetTable, ColumnMapping[] Columns)
{
    public string TargetName => $"{TargetSchema}.{TargetTable}";
}

public sealed record PipelineDefinition(
    Guid Id, string Name, string Source, string Target, TableMapping[] Tables);

public sealed class PipelineCatalog
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web) { WriteIndented = true };
    private readonly string path;
    private readonly SemaphoreSlim gate = new(1, 1);
    private PipelineDefinition[] definitions;

    public PipelineCatalog(IOptions<ReplicationOptions> options, IWebHostEnvironment environment)
    {
        path = Path.GetFullPath(options.Value.DefinitionFile, environment.ContentRootPath);
        definitions = File.Exists(path)
            ? JsonSerializer.Deserialize<PipelineDefinition[]>(File.ReadAllText(path), JsonOptions)
                ?? throw new InvalidDataException("The pipeline catalog must be a JSON array.")
            : [];
        if (definitions.Select(pipeline => pipeline.Id).Distinct().Count() != definitions.Length)
        {
            throw new InvalidDataException("Pipeline IDs must be unique.");
        }

        foreach (var pipeline in definitions)
        {
            Validate(pipeline);
        }
    }

    public IReadOnlyList<PipelineDefinition> All => Volatile.Read(ref definitions);

    public PipelineDefinition? Find(Guid id) => All.FirstOrDefault(pipeline => pipeline.Id == id);

    public async Task AddAsync(PipelineDefinition pipeline, CancellationToken token)
    {
        Validate(pipeline);
        await gate.WaitAsync(token);
        try
        {
            if (definitions.Any(existing => string.Equals(existing.Name, pipeline.Name, StringComparison.OrdinalIgnoreCase)))
            {
                throw new ReplicationException("Choose a unique pipeline name.");
            }

            var next = definitions.Append(pipeline).ToArray();
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            var temporary = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
            try
            {
                await File.WriteAllTextAsync(temporary, JsonSerializer.Serialize(next, JsonOptions), token);
                File.Move(temporary, path, overwrite: true);
                Volatile.Write(ref definitions, next);
            }
            finally
            {
                File.Delete(temporary);
            }
        }
        finally
        {
            gate.Release();
        }
    }

    internal static void Validate(PipelineDefinition pipeline)
    {
        if (pipeline.Id == Guid.Empty || string.IsNullOrWhiteSpace(pipeline.Name) || pipeline.Name.Length > 100
            || string.IsNullOrWhiteSpace(pipeline.Source) || string.IsNullOrWhiteSpace(pipeline.Target)
            || pipeline.Tables.Length is < 1 or > 100)
        {
            throw new ReplicationException("Provide a name, two configured connections, and between 1 and 100 mappings.");
        }

        if (pipeline.Tables.Select(table => table.CaptureInstance).Distinct(StringComparer.Ordinal).Count() != pipeline.Tables.Length
            || pipeline.Tables.Select(table => (table.TargetSchema, table.TargetTable)).Distinct().Count() != pipeline.Tables.Length)
        {
            throw new ReplicationException("Each capture instance and destination table can appear once per pipeline.");
        }

        foreach (var table in pipeline.Tables)
        {
            if (!Identifiers.ValidSqlServer(table.CaptureInstance) || table.CaptureInstance == SqlServerSource.MarkerCapture
                || !Identifiers.ValidPostgres(table.TargetSchema) || !Identifiers.ValidPostgres(table.TargetTable)
                || table.TargetSchema == PostgresTarget.MetadataSchema
                || table.TargetSchema.StartsWith("pg_", StringComparison.Ordinal)
                || table.TargetSchema == "information_schema"
                || table.Columns.Length is < 1 or > 512
                || table.Columns.Any(column => !Identifiers.ValidSqlServer(column.Source) || !Identifiers.ValidPostgres(column.Target))
                || table.Columns.Select(column => column.Source).Distinct(StringComparer.Ordinal).Count() != table.Columns.Length
                || table.Columns.Select(column => column.Target).Distinct(StringComparer.Ordinal).Count() != table.Columns.Length)
            {
                throw new ReplicationException($"Check the capture instance, destination, and unique column mappings for {table.TargetName}.");
            }
        }
    }
}

public sealed class DatabaseConnections(IOptions<ReplicationOptions> options) : IDisposable
{
    private readonly ReplicationOptions settings = options.Value;
    private readonly ConcurrentDictionary<string, Lazy<NpgsqlDataSource>> targets = new(StringComparer.OrdinalIgnoreCase);

    public IReadOnlyCollection<string> SourceNames => settings.Sources.Keys;
    public IReadOnlyCollection<string> TargetNames => settings.Targets.Keys;

    internal SqlConnection Source(string name)
    {
        if (!settings.Sources.TryGetValue(name, out var connectionString) || string.IsNullOrWhiteSpace(connectionString))
        {
            throw new ReplicationException($"The SQL Server connection {name} is missing.");
        }

        try
        {
            var builder = new SqlConnectionStringBuilder(connectionString)
            {
                ApplicationIntent = ApplicationIntent.ReadWrite,
                ApplicationName = "DataReplicator",
                Enlist = false
            };
            if (string.IsNullOrWhiteSpace(builder.InitialCatalog))
            {
                throw new ReplicationException("Set an explicit source database in the SQL Server connection.");
            }

            return new SqlConnection(builder.ConnectionString);
        }
        catch (ArgumentException)
        {
            throw new ReplicationException($"The SQL Server connection {name} is invalid.");
        }
    }

    internal NpgsqlDataSource Target(string name)
    {
        if (!settings.Targets.TryGetValue(name, out var connectionString) || string.IsNullOrWhiteSpace(connectionString))
        {
            throw new ReplicationException($"The PostgreSQL connection {name} is missing.");
        }

        return targets.GetOrAdd(name, _ => new Lazy<NpgsqlDataSource>(() =>
        {
            try
            {
                var builder = new NpgsqlConnectionStringBuilder(connectionString)
                {
                    ApplicationName = "DataReplicator",
                    CommandTimeout = settings.CommandTimeoutSeconds,
                    IncludeErrorDetail = false,
                    Enlist = false,
                    Multiplexing = false,
                    NoResetOnClose = false
                };
                if (string.IsNullOrWhiteSpace(builder.Database))
                {
                    throw new ReplicationException("Set an explicit destination database in the PostgreSQL connection.");
                }

                return NpgsqlDataSource.Create(builder.ConnectionString);
            }
            catch (ArgumentException)
            {
                throw new ReplicationException($"The PostgreSQL connection {name} is invalid.");
            }
        })).Value;
    }

    public void Dispose()
    {
        foreach (var target in targets.Values.Where(target => target.IsValueCreated))
        {
            target.Value.Dispose();
        }
    }
}
