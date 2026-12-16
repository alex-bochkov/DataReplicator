using System.Data.Common;
using System.Text.Json.Serialization;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Replication;

public enum EndpointKind { Source, Distributor, Target }

public sealed record ReplicationOptions
{
    public override string ToString() => nameof(ReplicationOptions);
    public string DefinitionFile { get; init; } = "data/pipelines.json";
    public string? OperatorPassword { get; init; }
    public Dictionary<string, string> Sources { get; init; } = new();
    public Dictionary<string, string> Targets { get; init; } = new();
    public Dictionary<string, string> Distributors { get; init; } = new();
    public AlertPolicy Alerts { get; init; } = new();
    public Guid NotificationRevision { get; init; }
    public NotificationSettings Notifications { get; init; } = new();
    public int ReconciliationMinutes { get; init; }
    public int ReconciliationRows { get; init; } = 500;
    public int PollSeconds { get; init; } = 2;
    public int CommandTimeoutSeconds { get; init; } = 120;
    public int MarkerTimeoutSeconds { get; init; } = 360;
    public int WindowTransactions { get; init; } = 64;
    public int WindowRows { get; init; } = 25000;
    public int WindowMiB { get; init; } = 64;
    public int RetentionHours { get; init; } = 24;
    public int DistributorLimitMiB { get; init; } = 10240;

    internal static bool Valid(ReplicationOptions options) =>
        options.PollSeconds is >= 1 and <= 300
        && options.ReconciliationMinutes is >= 0 and <= 1440
        && options.ReconciliationRows is >= 1 and <= 100_000
        && options.CommandTimeoutSeconds is >= 5 and <= 3600
        && options.MarkerTimeoutSeconds is >= 5 and <= 3600
        && options.WindowTransactions is >= 1 and <= 1000
        && options.WindowRows is >= 2 and <= 1_000_000
        && options.WindowMiB is >= 1 and <= 512
        && options.RetentionHours is >= 0 and <= 8760
        && options.DistributorLimitMiB is >= 1 and <= 1048576
        && !string.IsNullOrWhiteSpace(options.DefinitionFile);

    internal Dictionary<string, string> Endpoints(EndpointKind kind) => kind switch
    {
        EndpointKind.Source => Sources,
        EndpointKind.Distributor => Distributors,
        EndpointKind.Target => Targets,
        _ => throw new ReplicationException("Choose a supported connection type.")
    };

    internal string Connection(EndpointKind kind, string name)
    {
        if (!Endpoints(kind).TryGetValue(name, out var value) || string.IsNullOrWhiteSpace(value))
        {
            throw new ReplicationException($"The {kind} connection {name} is missing.");
        }
        return value;
    }
}

public sealed record ColumnMapping(string Source, string Target);

public sealed record TableMapping(
    string CaptureInstance, string TargetSchema, string TargetTable, ColumnMapping[] Columns)
{
    public string TargetName => $"{TargetSchema}.{TargetTable}";
}

public sealed record PipelineDefinition(
    Guid Id, string Name, string Source, string Target, TableMapping[] Tables,
    string? Distributor = null, Guid? StreamId = null)
{
    [JsonIgnore]
    public Guid EffectiveStreamId => StreamId ?? Id;
}

public sealed class PipelineCatalog
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web) { WriteIndented = true };
    private readonly string path;
    private readonly ControlPlane? control;
    private readonly IOptions<ReplicationOptions> settings;
    private readonly SemaphoreSlim gate = new(1, 1);
    private PipelineDefinition[] definitions;

    public PipelineCatalog(IOptions<ReplicationOptions> options, IWebHostEnvironment environment, ControlPlane? control = null)
    {
        this.control = control;
        settings = options;
        path = Path.GetFullPath(options.Value.DefinitionFile, environment.ContentRootPath);
        definitions = control?.IsManaged != true && File.Exists(path)
            ? JsonSerializer.Deserialize<PipelineDefinition[]>(File.ReadAllText(path), JsonOptions)
                ?? throw new InvalidDataException("The pipeline catalog must be a JSON array.")
            : [];
        ValidateCatalog(definitions, settings.Value);
    }

    public IReadOnlyList<PipelineDefinition> All => control?.IsManaged == true ? control.Definitions : Volatile.Read(ref definitions);

    public Guid NodeId => control?.NodeId ?? Guid.Empty;

    public Task RefreshAsync(CancellationToken token) => control?.RefreshAsync(token) ?? Task.CompletedTask;

    public PipelineDefinition? Find(Guid id) => All.FirstOrDefault(pipeline => pipeline.Id == id);

    public async Task AddAsync(PipelineDefinition pipeline, CancellationToken token)
    {
        Validate(pipeline);
        if (control?.IsManaged == true)
        {
            await control.AddPipelineAsync(pipeline, token);
            return;
        }
        await gate.WaitAsync(token);
        try
        {
            if (definitions.Any(existing => string.Equals(existing.Name, pipeline.Name, StringComparison.OrdinalIgnoreCase)))
            {
                throw new ReplicationException("Choose a unique pipeline name.");
            }

            var next = definitions.Append(pipeline).ToArray();
            ValidateCatalog(next, settings.Value);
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

    internal static void ValidateCatalog(PipelineDefinition[] pipelines, ReplicationOptions settings)
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var ids = new HashSet<Guid>();
        var streams = new Dictionary<Guid, string>();
        var destinations = new HashSet<(string, int, string, string, string)>();
        var distributors = new HashSet<(string, int, string)>();
        foreach (var pipeline in pipelines)
        {
            Validate(pipeline);
            if (!names.Add(pipeline.Name) || !ids.Add(pipeline.Id))
            {
                throw new ReplicationException("Each pipeline must have a unique name and ID.");
            }
            settings.Connection(EndpointKind.Source, pipeline.Source);
            var target = settings.Connection(EndpointKind.Target, pipeline.Target);
            foreach (var (host, port, db) in DatabaseConnections.Servers(target))
            {
                foreach (var table in pipeline.Tables)
                {
                    if (!destinations.Add((host, port, db, table.TargetSchema, table.TargetTable)))
                    {
                        throw new ReplicationException("Another pipeline already owns this destination table.");
                    }
                }
            }
            if (pipeline.Distributor is { } distributor)
            {
                var connection = settings.Connection(EndpointKind.Distributor, distributor);
                distributors.UnionWith(DatabaseConnections.Servers(connection));
                var signature = BoundPipeline.Fingerprint(new
                {
                    pipeline.Source, pipeline.Distributor,
                    Tables = pipeline.Tables.Select(t => new { t.CaptureInstance, Columns = t.Columns.Select(c => c.Source) })
                });
                if (!streams.TryAdd(pipeline.EffectiveStreamId, signature) && streams[pipeline.EffectiveStreamId] != signature)
                {
                    throw new ReplicationException("Subscriptions to one stream must share the source, distributor, ordered captures and ordered source columns.");
                }
            }
        }
        if (destinations.Any(t => distributors.Contains((t.Item1, t.Item2, t.Item3))))
        {
            throw new ReplicationException("Use separate databases for distribution and target data. They can share a server.");
        }
    }

    internal static void Validate(PipelineDefinition pipeline)
    {
        if (pipeline.Id == Guid.Empty || string.IsNullOrWhiteSpace(pipeline.Name) || pipeline.Name.Length > 100
            || string.IsNullOrWhiteSpace(pipeline.Source) || string.IsNullOrWhiteSpace(pipeline.Target)
            || pipeline.StreamId == Guid.Empty || (pipeline.StreamId.HasValue && pipeline.Distributor is null)
            || (pipeline.Distributor is not null && string.IsNullOrWhiteSpace(pipeline.Distributor))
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
            if (!Identifiers.ValidSqlServer(table.CaptureInstance) || table.CaptureInstance == SqlServerSource.LegacyMarkerCapture
                || !Identifiers.ValidPostgres(table.TargetSchema) || !Identifiers.ValidPostgres(table.TargetTable)
                || table.TargetSchema is PostgresTarget.MetadataSchema or "data_replicator_control" or "data_replicator_distributor"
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
    private readonly Dictionary<(EndpointKind, string), (string Connection, NpgsqlDataSource Pool)> pools = new();

    public IReadOnlyCollection<string> SourceNames => options.Value.Sources.Keys;
    public IReadOnlyCollection<string> DistributorNames => options.Value.Distributors.Keys;
    public IReadOnlyCollection<string> TargetNames => options.Value.Targets.Keys;

    internal SqlConnection Source(string name) => OpenSource(options.Value.Connection(EndpointKind.Source, name));

    internal static SqlConnection OpenSource(string connectionString)
    {
        try
        {
            var builder = new SqlConnectionStringBuilder(connectionString)
            {
                ApplicationIntent = ApplicationIntent.ReadWrite,
                ApplicationName = "DataReplicator",
                Enlist = false
            };
            if (string.IsNullOrWhiteSpace(builder.InitialCatalog) || string.IsNullOrWhiteSpace(builder.DataSource))
            {
                throw new ReplicationException("Set an explicit SQL Server and source database.");
            }
            return new SqlConnection(builder.ConnectionString);
        }
        catch (ArgumentException)
        {
            throw new ReplicationException("The SQL Server connection is invalid.");
        }
    }

    internal static NpgsqlConnectionStringBuilder Postgres(string connectionString, int seconds)
    {
        try
        {
            // Npgsql 10 saved Multiplexing=False in node profiles. Version 11
            // rejects both multiplexing settings, even when disabled. Parse
            // whole keys so quoted values containing semicolons stay intact.
            if (connectionString.Contains("Multiplexing", StringComparison.OrdinalIgnoreCase)
                || connectionString.Contains("Coalescing", StringComparison.OrdinalIgnoreCase))
            {
                var legacy = new DbConnectionStringBuilder { ConnectionString = connectionString };
                legacy.Remove("Multiplexing");
                legacy.Remove("Write Coalescing Buffer Threshold Bytes");
                legacy.Remove("WriteCoalescingBufferThresholdBytes");
                connectionString = legacy.ConnectionString;
            }

            var builder = new NpgsqlConnectionStringBuilder(connectionString)
            {
                ApplicationName = "DataReplicator",
                CommandTimeout = seconds,
                IncludeErrorDetail = false,
                Enlist = false,
                NoResetOnClose = false
            };
            if (string.IsNullOrWhiteSpace(builder.Database) || string.IsNullOrWhiteSpace(builder.Host))
            {
                throw new ReplicationException("Set an explicit PostgreSQL host and database.");
            }
            return builder;
        }
        catch (ArgumentException)
        {
            throw new ReplicationException("The PostgreSQL connection is invalid.");
        }
    }

    internal static IEnumerable<(string Host, int Port, string Database)> Servers(string connectionString)
    {
        var builder = Postgres(connectionString, 30);
        foreach (var hostname in builder.Host!.Split(',', StringSplitOptions.TrimEntries))
        {
            var host = hostname.ToLowerInvariant().TrimEnd('.');
            var port = builder.Port;
            var colon = host.LastIndexOf(':');
            if (colon > 0 && (host.IndexOf(':') == colon || host[colon - 1] == ']')
                && int.TryParse(host[(colon + 1)..], out var explicitPort))
            {
                host = host[..colon];
                port = explicitPort;
            }
            if (host is "127.0.0.1" or "[::1]" or "::1") host = "localhost";
            yield return (host, port, builder.Database!);
        }
    }

    internal NpgsqlDataSource Target(string name) => Pool(EndpointKind.Target, name);
    internal NpgsqlDataSource Distributor(string name) => Pool(EndpointKind.Distributor, name);

    internal static string PoolConnection(EndpointKind kind, string configured, int seconds)
    {
        var builder = Postgres(configured, seconds);
        // Reuse the parameterized schema and DML plans on a session. Leave
        // distributor, control, unpooled and explicit operator settings alone.
        if (kind == EndpointKind.Target && builder.Pooling && !builder.ShouldSerialize("Max Auto Prepare"))
            builder.MaxAutoPrepare = 32;
        return builder.ConnectionString;
    }

    private NpgsqlDataSource Pool(EndpointKind kind, string name)
    {
        lock (pools)
        {
            var settings = options.Value;
            var connection = PoolConnection(kind, settings.Connection(kind, name), settings.CommandTimeoutSeconds);
            var key = (kind, name);
            if (pools.TryGetValue(key, out var current) && current.Connection == connection) return current.Pool;
            var pool = NpgsqlDataSource.Create(connection);
            pools[key] = (connection, pool);
            current.Pool?.Dispose();
            return pool;
        }
    }

    public void Dispose()
    {
        lock (pools)
        {
            foreach (var entry in pools.Values) entry.Pool.Dispose();
            pools.Clear();
        }
    }
}
