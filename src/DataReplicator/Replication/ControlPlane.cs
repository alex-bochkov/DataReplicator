using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DataReplicator.Replication;

public sealed record NodeStorage(string DirectoryPath);
public sealed record ClusterNode(Guid Id, string Host, DateTime LastSeenUtc, bool Enabled, bool Online);

// The local file contains only protected credentials for this node. Each revision is
// encrypted and authenticated as a unit so readers cannot mix pipeline and endpoint revisions.
public sealed class ControlPlane : IOptions<ReplicationOptions>
{
    private sealed record Node(Guid Site, Guid Id, string Connection, byte[] Salt, byte[] EncryptionKey);
    private sealed record Catalog(ReplicationOptions Settings, PipelineDefinition[] Pipelines, byte[]? OperatorVerifier);
    private sealed record Snapshot(long Revision, Catalog Catalog);

    private readonly SemaphoreSlim gate = new(1, 1);
    private readonly IDataProtector protector;
    private readonly string path;
    private readonly bool legacy;
    private volatile Node? node;
    private volatile Snapshot snapshot;
    private volatile bool enabled;
    private long lastBeat;
    private long connectionVersion;

    public ControlPlane(IOptionsMonitor<ReplicationOptions> defaults, IDataProtectionProvider protection,
        NodeStorage storage, IWebHostEnvironment environment)
    {
        protector = protection.CreateProtector("DataReplicator.Node.v1");
        path = Path.Combine(storage.DirectoryPath, "node.bin");
        var fallback = defaults.CurrentValue;
        legacy = fallback.OperatorPassword is not null || fallback.Sources.Count + fallback.Targets.Count +
            fallback.Distributors.Count > 0 || File.Exists(Path.GetFullPath(fallback.DefinitionFile, environment.ContentRootPath));
        if (File.Exists(path))
        {
            node = JsonSerializer.Deserialize<Node>(protector.Unprotect(File.ReadAllBytes(path)))
                ?? throw new InvalidDataException("Invalid DataReplicator node file.");
            fallback = new ReplicationOptions();
        }
        snapshot = new Snapshot(0, new Catalog(fallback, [], null));
    }

    public bool IsManaged => node is not null;
    public long ConnectionVersion => Interlocked.Read(ref connectionVersion);
    public bool AllowWork => IsManaged ? enabled && Ready : legacy;
    public bool NeedsSetup => !legacy && node is null;
    public bool Ready => IsManaged ? snapshot.Revision > 0 : Value.OperatorPassword is { Length: >= 16 and <= 512 };
    public Guid NodeId => node?.Id ?? Guid.Empty;
    public ReplicationOptions Value => snapshot.Catalog.Settings;
    internal (long Revision, ReplicationOptions Settings) MonitoringSettings
    {
        get
        {
            var current = snapshot;
            return (current.Revision, current.Catalog.Settings);
        }
    }

    internal IReadOnlyList<PipelineDefinition> Definitions => snapshot.Catalog.Pipelines;

    public string? Authenticate(string password)
    {
        if (!Ready) return null;
        if (node is not { } access)
        {
            return CryptographicOperations.FixedTimeEquals(SHA256.HashData(Encoding.UTF8.GetBytes(password)),
                SHA256.HashData(Encoding.UTF8.GetBytes(Value.OperatorPassword!))) ? "Admin" : null;
        }

        var candidate = Derive(password, access.Salt);
        try
        {
            if (CryptographicOperations.FixedTimeEquals(candidate, access.EncryptionKey)) return "Admin";
            var verifier = snapshot.Catalog.OperatorVerifier;
            return verifier is not null && CryptographicOperations.FixedTimeEquals(OperatorVerifier(candidate), verifier)
                ? "Operator" : null;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(candidate);
        }
    }

    public async Task InitializeAsync(string connectionString, string password, string? operatorPassword,
        bool join, CancellationToken token)
    {
        await gate.WaitAsync(token);
        try
        {
            if (!NeedsSetup || File.Exists(path)) throw new ReplicationException("This node is already configured.");
            if (password.Length is < 16 or > 512 || string.IsNullOrWhiteSpace(password)
                || (operatorPassword is not null && (operatorPassword.Length is < 16 or > 512 ||
                    string.IsNullOrWhiteSpace(operatorPassword) || operatorPassword == password)))
            {
                throw new ReplicationException("Use distinct passwords, each between 16 and 512 characters.");
            }
            var builder = DatabaseConnections.Postgres(connectionString, 15);
            builder.Timeout = 15;
            var connectionText = builder.ConnectionString;
            await using var db = new NpgsqlConnection(connectionText);
            await db.OpenAsync(token);
            await using var tx = await db.BeginTransactionAsync(token);
            Node access;
            Snapshot initial;
            if (join)
            {
                await using var read = new NpgsqlCommand("""
                    SELECT site, salt, revision, payload FROM data_replicator_control.catalog WHERE singleton FOR UPDATE
                    """, db, tx);
                await using var row = await read.ExecuteReaderAsync(token);
                if (!await row.ReadAsync(token)) throw new ReplicationException("The control database is not initialized.");
                var salt = row.GetFieldValue<byte[]>(1);
                access = new Node(row.GetGuid(0), Guid.NewGuid(), connectionText, salt, Derive(password, salt));
                initial = Decode(access, row.GetInt64(2), row.GetFieldValue<byte[]>(3));
            }
            else
            {
                var salt = RandomNumberGenerator.GetBytes(32);
                access = new Node(Guid.NewGuid(), Guid.NewGuid(), connectionText, salt, Derive(password, salt));
                initial = new Snapshot(1, new Catalog(new ReplicationOptions(), [],
                    operatorPassword is null ? null : OperatorVerifier(Derive(operatorPassword, salt))));
                // An existing control database must be joined explicitly. Never replace it.
                await using var create = new NpgsqlCommand("""
                    CREATE SCHEMA IF NOT EXISTS data_replicator_control;
                    CREATE TABLE data_replicator_control.catalog (
                        singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                        site uuid NOT NULL, salt bytea NOT NULL, revision bigint NOT NULL, payload bytea NOT NULL);
                    CREATE TABLE data_replicator_control.nodes (
                        node_id uuid PRIMARY KEY, host text NOT NULL, last_seen timestamptz NOT NULL DEFAULT now(),
                        enabled boolean NOT NULL DEFAULT true);
                    CREATE TABLE data_replicator_control.audit (
                        event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, occurred_at timestamptz DEFAULT now(),
                        node_id uuid NOT NULL, revision bigint NOT NULL, operation text NOT NULL);
                    """ + AlertStore.Ddl, db, tx);
                await create.ExecuteNonQueryAsync(token);
                await using var insert = new NpgsqlCommand("""
                    INSERT INTO data_replicator_control.catalog (site, salt, revision, payload) VALUES ($1,$2,1,$3)
                    """, db, tx);
                insert.Parameters.AddWithValue(access.Site);
                insert.Parameters.AddWithValue(salt);
                insert.Parameters.AddWithValue(Encode(access, initial));
                await insert.ExecuteNonQueryAsync(token);
            }

            await using var register = new NpgsqlCommand("""
                INSERT INTO data_replicator_control.nodes (node_id, host) VALUES ($1,$2)
                """, db, tx);
            register.Parameters.AddWithValue(access.Id);
            register.Parameters.AddWithValue(Environment.MachineName);
            await register.ExecuteNonQueryAsync(token);
            await AuditAsync(db, tx, access.Id, initial.Revision, join ? "Join node" : "Create site", token);
            await PersistNodeAsync(access, initial, true, tx, replace: false, token);
        }
        finally
        {
            gate.Release();
        }
    }

    // Verify against the protected local node before opening a connection. This also works
    // after a restart if the old database password expired and no catalog could be loaded.
    internal async Task RecoverAsync(string connectionString, string password, CancellationToken token)
    {
        await gate.WaitAsync(token);
        try
        {
            var prior = node ?? throw new ReplicationException("Configure this node before updating its connection.");
            var proof = Derive(password, prior.Salt);
            try
            {
                if (!CryptographicOperations.FixedTimeEquals(proof, prior.EncryptionKey))
                    throw new ReplicationException("The administrator password did not match.");
            }
            finally
            {
                CryptographicOperations.ZeroMemory(proof);
            }
            var builder = DatabaseConnections.Postgres(connectionString, 15);
            builder.Timeout = 15;
            var access = prior with { Connection = builder.ConnectionString };
            await using var db = new NpgsqlConnection(access.Connection);
            await db.OpenAsync(token);
            await using var tx = await db.BeginTransactionAsync(token);
            Snapshot current;
            bool workerEnabled;
            await using var read = new NpgsqlCommand("""
                SELECT c.revision, c.payload, n.enabled
                FROM data_replicator_control.catalog c JOIN data_replicator_control.nodes n ON n.node_id=$1
                WHERE c.site=$2 AND c.salt=$3 AND c.singleton FOR UPDATE OF c
                """, db, tx);
            read.Parameters.AddWithValue(access.Id);
            read.Parameters.AddWithValue(access.Site);
            read.Parameters.AddWithValue(access.Salt);
            await using (var row = await read.ExecuteReaderAsync(token))
            {
                if (!await row.ReadAsync(token) || row.GetInt64(0) < snapshot.Revision)
                    throw new ReplicationException("Reconnect to the current catalog for this node.");
                current = Decode(access, row.GetInt64(0), row.GetFieldValue<byte[]>(1));
                workerEnabled = row.GetBoolean(2);
            }
            await AuditAsync(db, tx, access.Id, current.Revision, "Update node control connection", token);
            await PersistNodeAsync(access, current, workerEnabled, tx, replace: true, token);
        }
        finally
        {
            gate.Release();
        }
    }

    private async Task PersistNodeAsync(Node access, Snapshot current, bool workerEnabled, NpgsqlTransaction tx,
        bool replace, CancellationToken token)
    {
        var temporary = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            var plaintext = JsonSerializer.SerializeToUtf8Bytes(access);
            try
            {
                await File.WriteAllBytesAsync(temporary, protector.Protect(plaintext), token);
            }
            finally
            {
                CryptographicOperations.ZeroMemory(plaintext);
            }
            await tx.CommitAsync(token);
            File.Move(temporary, path, overwrite: replace);
            snapshot = current;
            node = access;
            enabled = workerEnabled;
            if (replace) Interlocked.Increment(ref connectionVersion);
        }
        finally
        {
            File.Delete(temporary);
        }
    }

    internal async Task<NpgsqlConnection> OpenControlConnectionAsync(CancellationToken token, bool dedicated = false)
    {
        var access = node ?? throw new ReplicationException("This operation requires a shared control database.");
        // Session advisory locks must be released on disconnect, including when no other
        // connection would check out and reset a pooled physical session.
        var connection = DatabaseConnections.Postgres(access.Connection, 15);
        if (dedicated) connection.Pooling = false;
        var db = new NpgsqlConnection(connection.ConnectionString);
        try
        {
            await db.OpenAsync(token);
            return db;
        }
        catch
        {
            await db.DisposeAsync();
            throw;
        }
    }

    public async Task<IReadOnlyList<ClusterNode>> NodesAsync(CancellationToken token)
    {
        await using var db = await OpenControlConnectionAsync(token);
        await using var query = new NpgsqlCommand("""
            SELECT node_id, host, last_seen, enabled, last_seen > now() - interval '20 seconds'
            FROM data_replicator_control.nodes ORDER BY host, node_id
            """, db);
        var nodes = new List<ClusterNode>();
        await using var rows = await query.ExecuteReaderAsync(token);
        while (await rows.ReadAsync(token))
        {
            nodes.Add(new ClusterNode(rows.GetGuid(0), rows.GetString(1), rows.GetDateTime(2), rows.GetBoolean(3), rows.GetBoolean(4)));
        }
        return nodes;
    }

    public async Task SetNodeEnabledAsync(Guid nodeId, bool enabled, CancellationToken token)
    {
        await gate.WaitAsync(token);
        try
        {
            await using var db = await OpenControlConnectionAsync(token);
            await using var tx = await db.BeginTransactionAsync(token);
            // Serialize membership changes with join, and evaluate the last-online-node rule
            // in the next statement so it sees the preceding administrator's commit.
            await using var read = new NpgsqlCommand(
                "SELECT revision FROM data_replicator_control.catalog WHERE singleton AND site=$1 FOR UPDATE", db, tx);
            read.Parameters.AddWithValue(node!.Site);
            if (await read.ExecuteScalarAsync(token) is not long revision)
                throw new ReplicationException("The shared catalog has changed identity.");
            await using var update = new NpgsqlCommand("""
                UPDATE data_replicator_control.nodes SET enabled = $2
                WHERE node_id = $1 AND ($2 OR EXISTS (
                    SELECT 1 FROM data_replicator_control.nodes
                    WHERE node_id <> $1 AND enabled AND last_seen > now() - interval '20 seconds'))
                """, db, tx);
            update.Parameters.AddWithValue(nodeId);
            update.Parameters.AddWithValue(enabled);
            if (await update.ExecuteNonQueryAsync(token) != 1)
                throw new ReplicationException("Check the node ID and keep at least one other online worker enabled.");
            await AuditAsync(db, tx, NodeId, revision, $"{(enabled ? "Enable" : "Disable")} node {nodeId}", token);
            await tx.CommitAsync(token);
            if (nodeId == NodeId) this.enabled = enabled;
        }
        finally
        {
            gate.Release();
        }
    }

    public Task RefreshAsync(CancellationToken token) =>
        node is null ? Task.CompletedTask : AccessAsync(null, null, token);

    public async Task<string> TestEndpointAsync(EndpointKind kind, string name, string? connectionString, CancellationToken token)
    {
        if (!Enum.IsDefined(kind)) throw new ReplicationException("Choose a supported connection type.");
        var text = string.IsNullOrWhiteSpace(connectionString) ? Value.Connection(kind, name) : connectionString;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        if (kind == EndpointKind.Source)
        {
            await using var sql = DatabaseConnections.OpenSource(text);
            await sql.OpenAsync(timeout.Token);
            return sql.Database;
        }
        await using var db = new NpgsqlConnection(DatabaseConnections.Postgres(text, 15).ConnectionString);
        await db.OpenAsync(timeout.Token);
        return db.Database;
    }

    public async Task SaveEndpointAsync(EndpointKind kind, string name, string connectionString, bool replace, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(name) || name.Length > 100 || name.Trim() != name || name.Any(char.IsControl)
            || string.IsNullOrWhiteSpace(connectionString))
        {
            throw new ReplicationException("Enter a connection string and a valid name of up to 100 characters.");
        }
        await TestEndpointAsync(kind, name, connectionString, token);
        await AccessAsync($"{(replace ? "Edit" : "Add")} {kind} {name}", catalog =>
        {
            var endpoints = catalog.Settings.Endpoints(kind);
            if (replace)
            {
                var original = catalog.Settings.Connection(kind, name);
                if (InUse(catalog, kind, name) && !SameDatabase(kind, original, connectionString))
                    throw new ReplicationException("A connection in use cannot change its server or database.");
            }
            else if (endpoints.Keys.Contains(name, StringComparer.OrdinalIgnoreCase))
            {
                throw new ReplicationException("Choose a unique connection name.");
            }
            endpoints[name] = connectionString;
            return catalog;
        }, token);
    }

    public Task RemoveEndpointAsync(EndpointKind kind, string name, CancellationToken token) =>
        AccessAsync($"Remove {kind} {name}", catalog =>
        {
            if (InUse(catalog, kind, name)) throw new ReplicationException("The connection is used by a pipeline.");
            if (!catalog.Settings.Endpoints(kind).Remove(name)) throw new ReplicationException("Connection not found.");
            return catalog;
        }, token);

    private static bool InUse(Catalog catalog, EndpointKind kind, string name) => catalog.Pipelines.Any(p => kind switch
    {
        EndpointKind.Source => p.Source == name,
        EndpointKind.Distributor => p.Distributor == name,
        _ => p.Target == name
    });

    private static bool SameDatabase(EndpointKind kind, string original, string replacement)
    {
        if (kind != EndpointKind.Source)
            return DatabaseConnections.Servers(original).SequenceEqual(DatabaseConnections.Servers(replacement));
        using var prior = DatabaseConnections.OpenSource(original);
        using var next = DatabaseConnections.OpenSource(replacement);
        return string.Equals(prior.DataSource, next.DataSource, StringComparison.OrdinalIgnoreCase) && prior.Database == next.Database;
    }

    public Task SaveAlertsAsync(AlertPolicy settings, CancellationToken token) =>
        AccessAsync("Update alert policies", catalog => catalog with
        {
            Settings = catalog.Settings with { Alerts = settings }
        }, token);

    public Task SaveNotificationsAsync(NotificationSettings settings, CancellationToken token) =>
        AccessAsync("Update notification channels", catalog => catalog with
        {
            Settings = catalog.Settings with
            {
                Notifications = settings.MergeSecrets(catalog.Settings.Notifications),
                NotificationRevision = Guid.NewGuid()
            }
        }, token);

    public Task SaveSettingsAsync(ReplicationOptions settings, CancellationToken token) =>
        AccessAsync("Update replication limits", catalog => catalog with
        {
            Settings = catalog.Settings with
            {
                PollSeconds = settings.PollSeconds, CommandTimeoutSeconds = settings.CommandTimeoutSeconds,
                MarkerTimeoutSeconds = settings.MarkerTimeoutSeconds, WindowTransactions = settings.WindowTransactions,
                ReconciliationMinutes = settings.ReconciliationMinutes, ReconciliationRows = settings.ReconciliationRows,
                WindowRows = settings.WindowRows, WindowMiB = settings.WindowMiB,
                RetentionHours = settings.RetentionHours, DistributorLimitMiB = settings.DistributorLimitMiB
            }
        }, token);

    internal Task AddPipelineAsync(PipelineDefinition pipeline, CancellationToken token) =>
        AccessAsync($"Add pipeline {pipeline.Id}", catalog => catalog with { Pipelines = [.. catalog.Pipelines, pipeline] }, token);

    // Read the authoritative revision under a row lock on every mutation, including
    // endpoint removal. A concurrent node cannot overwrite a new pipeline or remove its alias.
    private async Task AccessAsync(string? operation, Func<Catalog, Catalog>? change, CancellationToken token)
    {
        await gate.WaitAsync(token);
        try
        {
            var access = node ?? throw new ReplicationException("This operation requires a shared control database.");
            await using var db = await OpenControlConnectionAsync(token);
            await using var tx = change is not null ? await db.BeginTransactionAsync(token) : null;
            if (change is null && (lastBeat == 0 || Environment.TickCount64 - lastBeat >= 5000))
            {
                await using var heartbeat = new NpgsqlCommand("""
                    UPDATE data_replicator_control.nodes SET last_seen = clock_timestamp(), host = $2
                    WHERE node_id = $1 AND EXISTS (SELECT 1 FROM data_replicator_control.catalog WHERE site = $3)
                    """, db);
                heartbeat.Parameters.AddWithValue(access.Id);
                heartbeat.Parameters.AddWithValue(Environment.MachineName);
                heartbeat.Parameters.AddWithValue(access.Site);
                await heartbeat.ExecuteNonQueryAsync(token);
                lastBeat = Environment.TickCount64;
            }
            const string sql = """
                SELECT site, revision, CASE WHEN revision <> $1 THEN payload END, n.enabled
                FROM data_replicator_control.catalog c JOIN data_replicator_control.nodes n ON n.node_id=$2
                WHERE singleton
                """;
            await using var command = new NpgsqlCommand(change is null ? sql : sql + " FOR UPDATE OF c", db, tx);
            command.Parameters.AddWithValue(change is null ? snapshot.Revision : -1L);
            command.Parameters.AddWithValue(access.Id);
            Snapshot current;
            await using (var row = await command.ExecuteReaderAsync(token))
            {
                if (!await row.ReadAsync(token) || row.GetGuid(0) != access.Site || row.GetInt64(1) < snapshot.Revision)
                    throw new ReplicationException("The shared catalog is missing, has changed identity or was rolled back.");
                enabled = row.GetBoolean(3);
                if (row.IsDBNull(2)) return;
                current = Decode(access, row.GetInt64(1), row.GetFieldValue<byte[]>(2));
            }
            if (change is not null)
            {
                current = new Snapshot(checked(current.Revision + 1), change(current.Catalog));
                Check(current.Catalog);
                await using var save = new NpgsqlCommand("""
                    UPDATE data_replicator_control.catalog SET revision = $1, payload = $2 WHERE singleton
                    """, db, tx);
                save.Parameters.AddWithValue(current.Revision);
                save.Parameters.AddWithValue(Encode(access, current));
                await save.ExecuteNonQueryAsync(token);
                await AuditAsync(db, tx!, access.Id, current.Revision, operation!, token);
                await tx!.CommitAsync(token);
            }
            snapshot = current;
        }
        finally
        {
            gate.Release();
        }
    }

    private static async Task AuditAsync(NpgsqlConnection db, NpgsqlTransaction tx, Guid nodeId, long revision,
        string operation, CancellationToken token)
    {
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO data_replicator_control.audit (node_id, revision, operation) VALUES ($1,$2,$3)
            """, db, tx);
        cmd.Parameters.AddWithValue(nodeId);
        cmd.Parameters.AddWithValue(revision);
        cmd.Parameters.AddWithValue(operation);
        await cmd.ExecuteNonQueryAsync(token);
    }

    private static void Check(Catalog catalog)
    {
        if (!ReplicationOptions.Valid(catalog.Settings)) throw new ReplicationException("Check replication intervals and window limits.");
        catalog.Settings.Alerts.Validate();
        catalog.Settings.Notifications.Validate();
        PipelineCatalog.ValidateCatalog(catalog.Pipelines, catalog.Settings);
    }

    private static byte[] Derive(string password, byte[] salt) =>
        Rfc2898DeriveBytes.Pbkdf2(password, salt, 600_000, HashAlgorithmName.SHA256, 32);

    private static byte[] OperatorVerifier(byte[] derived) => HMACSHA256.HashData(derived, "DataReplicator.Operator.v1"u8);
    private static byte[] Context(Node access, long revision) =>
        Encoding.UTF8.GetBytes(FormattableString.Invariant($"DataReplicator.v1/{access.Site:N}/{revision}"));

    private static byte[] Encode(Node access, Snapshot value)
    {
        var data = JsonSerializer.SerializeToUtf8Bytes(value.Catalog);
        try
        {
            using var aes = new AesGcm(access.EncryptionKey, 16);
            var result = new byte[28 + data.Length];
            RandomNumberGenerator.Fill(result.AsSpan(0, 12));
            aes.Encrypt(result.AsSpan(0, 12), data, result.AsSpan(28), result.AsSpan(12, 16), Context(access, value.Revision));
            return result;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(data);
        }
    }

    private static Snapshot Decode(Node access, long revision, byte[] value)
    {
        if (value.Length <= 28 || revision < 1) throw new ReplicationException("Invalid shared catalog.");
        var data = new byte[value.Length - 28];
        try
        {
            using var aes = new AesGcm(access.EncryptionKey, 16);
            aes.Decrypt(value.AsSpan(0, 12), value.AsSpan(28), value.AsSpan(12, 16), data, Context(access, revision));
            var catalog = JsonSerializer.Deserialize<Catalog>(data) ?? throw new ReplicationException("Invalid shared catalog.");
            Check(catalog);
            return new Snapshot(revision, catalog);
        }
        catch (CryptographicException)
        {
            throw new ReplicationException("Could not authenticate the shared catalog. Check the database and administrator password.");
        }
        finally
        {
            CryptographicOperations.ZeroMemory(data);
        }
    }
}
