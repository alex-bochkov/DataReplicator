using System.Net;
using System.Net.Http.Headers;
using System.Net.Mail;
using System.Text;

namespace DataReplicator.Replication;

public sealed record NotificationSettings
{
    public bool EmailEnabled { get; init; }
    public string? SmtpHost { get; init; }
    public int SmtpPort { get; init; } = 587;
    public string? SmtpUser { get; init; }
    public string? SmtpPassword { get; init; }
    public string? EmailFrom { get; init; }
    public string? EmailTo { get; init; }
    public bool WebhookEnabled { get; init; }
    public string? WebhookUrl { get; init; }
    public string? WebhookToken { get; init; }

    public override string ToString() => nameof(NotificationSettings);

    // Merge against the catalog revision locked by the writer. Never send an old
    // password to another server or forward a bearer token to a replacement URL.
    public NotificationSettings MergeSecrets(NotificationSettings previous)
    {
        var sameAccount = string.Equals(SmtpHost, previous.SmtpHost, StringComparison.OrdinalIgnoreCase)
            && SmtpPort == previous.SmtpPort && SmtpUser == previous.SmtpUser;
        var url = string.IsNullOrWhiteSpace(WebhookUrl) ? previous.WebhookUrl : WebhookUrl;
        return this with
        {
            SmtpPassword = !EmailEnabled ? null : !string.IsNullOrEmpty(SmtpPassword) ? SmtpPassword
                : sameAccount ? previous.SmtpPassword : null,
            WebhookUrl = WebhookEnabled ? url : null,
            WebhookToken = !WebhookEnabled ? null : !string.IsNullOrWhiteSpace(WebhookToken) ? WebhookToken
                : url == previous.WebhookUrl ? previous.WebhookToken : null
        };
    }

    public void Validate()
    {
        if (EmailEnabled)
        {
            if (string.IsNullOrWhiteSpace(SmtpHost) || SmtpHost.Length > 253 ||
                Uri.CheckHostName(SmtpHost) == UriHostNameType.Unknown || SmtpPort is < 1 or > 65535)
                throw new ReplicationException("Enter a valid SMTP server and port.");
            if (string.IsNullOrWhiteSpace(SmtpUser) != string.IsNullOrEmpty(SmtpPassword) ||
                SmtpUser is { Length: > 512 } || SmtpUser?.Any(char.IsControl) == true || SmtpPassword is { Length: > 4096 })
                throw new ReplicationException("Enter both SMTP account and password, or leave both blank for a relay. Re-enter the password after changing the server, port or account.");
            if (!ValidAddress(EmailFrom) || !ValidRecipients(EmailTo))
                throw new ReplicationException("Use one sender address and up to 50 comma-separated recipient addresses without display names.");
        }
        if (WebhookEnabled)
        {
            if (string.IsNullOrWhiteSpace(WebhookUrl) || WebhookUrl.Length > 4096 ||
                WebhookUrl.Any(char.IsWhiteSpace) || WebhookUrl.Any(char.IsControl) ||
                !Uri.TryCreate(WebhookUrl, UriKind.Absolute, out var uri) || uri.Scheme != Uri.UriSchemeHttps ||
                uri.Host.Length == 0 || uri.UserInfo.Length > 0 || uri.Fragment.Length > 0)
                throw new ReplicationException("Enter an HTTPS webhook URL without embedded user credentials, spaces or fragments.");
            if (WebhookToken is { Length: > 4096 } || WebhookToken?.Any(c => c < '!' || c > '~') == true)
                throw new ReplicationException("Enter a bearer token without spaces or control characters.");
        }
    }

    private static bool ValidRecipients(string? value)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > 4096 || value.Any(char.IsControl)) return false;
        var addresses = value.Split(',', StringSplitOptions.TrimEntries);
        return addresses.Length <= 50 && addresses.All(ValidAddress);
    }

    private static bool ValidAddress(string? address) =>
        address is { Length: > 0 and <= 320 } && !address.Any(char.IsControl) &&
        MailAddress.TryCreate(address, out var parsed) && parsed.Address == address;
}

public sealed class NotificationSender : IDisposable
{
    // Webhook paths may contain secrets. Keep this client out of URL-logging
    // handlers and never follow redirects or carry cookies between requests.
    private readonly HttpClient client;
    public NotificationSender() : this(new SocketsHttpHandler
    {
        AllowAutoRedirect = false, UseCookies = false, PooledConnectionLifetime = TimeSpan.FromMinutes(5)
    }) { }

    internal NotificationSender(HttpMessageHandler handler) => client = new HttpClient(handler);

    public async Task SendAsync(NotificationSettings settings, string channel, NotificationMessage message,
        CancellationToken token)
    {
        settings.Validate();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        try
        {
            timeout.Token.ThrowIfCancellationRequested();
            switch (channel)
            {
                case "Email" when settings.EmailEnabled:
                    using (var mail = CreateMail(settings, message))
                    using (var smtp = new SmtpClient(settings.SmtpHost, settings.SmtpPort)
                    {
                        EnableSsl = true,
                        Credentials = string.IsNullOrWhiteSpace(settings.SmtpUser)
                            ? null : new NetworkCredential(settings.SmtpUser, settings.SmtpPassword)
                    })
                    {
                        await smtp.SendMailAsync(mail, timeout.Token);
                    }
                    break;
                case "Webhook" when settings.WebhookEnabled:
                    using (var request = new HttpRequestMessage(HttpMethod.Post, settings.WebhookUrl))
                    {
                        request.Content = JsonContent.Create(message);
                        request.Headers.Add("Idempotency-Key", message.EventId.ToString("D"));
                        if (!string.IsNullOrEmpty(settings.WebhookToken))
                            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", settings.WebhookToken);
                        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);
                        if (!response.IsSuccessStatusCode)
                            throw new ReplicationException($"The webhook returned HTTP {(int)response.StatusCode}.");
                    }
                    break;
                default:
                    throw new ReplicationException("Choose an enabled notification channel.");
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw new OperationCanceledException(token);
        }
        catch (OperationCanceledException)
        {
            throw new ReplicationException("Notification delivery timed out.");
        }
        catch (ReplicationException) { throw; }
        catch (Exception)
        {
            // The original exception can include a URL, credentials or server reply.
            throw new ReplicationException("Notification delivery failed. Check the destination, credentials and TLS settings.");
        }
    }

    internal static MailMessage CreateMail(NotificationSettings settings, NotificationMessage message)
    {
        var subject = $"[DataReplicator] {message.Transition} | {message.Severity} | {message.Pipeline} | {message.Rule}";
        var mail = new MailMessage
        {
            From = new MailAddress(settings.EmailFrom!),
            Subject = subject.Replace('\r', ' ').Replace('\n', ' '),
            SubjectEncoding = Encoding.UTF8,
            BodyEncoding = Encoding.UTF8,
            Body = $"""
                {message.Transition} | {message.Severity}
                {message.Pipeline} / {message.Rule}
                {message.OccurredAtUtc:u}

                {message.Detail}

                Incident ID  {message.IncidentId:D}
                Event ID     {message.EventId:D}
                """
        };
        foreach (var address in settings.EmailTo!.Split(',', StringSplitOptions.TrimEntries)) mail.To.Add(address);
        mail.Headers.Add("Message-ID", $"<{message.EventId:N}@datareplicator.invalid>");
        return mail;
    }

    public void Dispose() => client.Dispose();
}
