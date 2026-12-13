using System.Net;
using System.Net.Http.Json;
using System.Reflection;
using DataReplicator.Pages;
using DataReplicator.Replication;
using Microsoft.AspNetCore.Authorization;

namespace DataReplicator.Tests;

public sealed class NotificationSenderTests
{
    private static NotificationSettings Channels => new()
    {
        EmailEnabled = true, SmtpHost = "smtp.example.test", SmtpUser = "user", SmtpPassword = "example password",
        EmailFrom = "sender@example.test", EmailTo = "team@example.test, oncall@example.test",
        WebhookEnabled = true, WebhookUrl = "https://receiver.example.test/path?key=secret", WebhookToken = "test-token"
    };

    private static NotificationMessage Recovery => new(Guid.NewGuid(), Guid.NewGuid(), "Pipeline A", "Reader",
        "Critical", "Recovered", "Reader is responding again.", DateTime.UtcNow);

    [Fact]
    public void AdminOnlySettingsPreserveSecretsOnlyForTheSameDestination()
    {
        Assert.Equal("Admin", typeof(NotificationsModel).GetCustomAttribute<AuthorizeAttribute>()?.Roles);
        var original = Channels;
        original.Validate();
        Assert.Equal(nameof(NotificationSettings), original.ToString());
        var edited = original with { WebhookUrl = null, WebhookToken = null, SmtpPassword = null };
        Assert.Equal(original, edited.MergeSecrets(original));
        foreach (var change in new[]
        {
            edited with { SmtpHost = "other.example.test" }, edited with { SmtpPort = 25 }, edited with { SmtpUser = "other" }
        })
        {
            var merged = change.MergeSecrets(original);
            Assert.Null(merged.SmtpPassword);
            Assert.Throws<ReplicationException>(merged.Validate);
        }
        var replacement = edited with { WebhookUrl = "https://receiver.example.test/new" };
        Assert.Null(replacement.MergeSecrets(original).WebhookToken);
        var off = (original with { EmailEnabled = false, WebhookEnabled = false }).MergeSecrets(original);
        Assert.Null(off.SmtpPassword);
        Assert.Null(off.WebhookUrl);
        Assert.Null(off.WebhookToken);
        Assert.Throws<ReplicationException>(edited.MergeSecrets(off).Validate);
    }

    [Theory]
    [InlineData("http://example.test/secret")]
    [InlineData("https://user:secret@example.test/")]
    [InlineData("https://example.test/#secret")]
    [InlineData("https://example.test/secret\r\n")]
    [InlineData("/secret")]
    public void RejectsInvalidWebhooksWithoutEchoingSecrets(string url)
    {
        var settings = Channels with { WebhookUrl = url };
        var error = Assert.Throws<ReplicationException>(settings.Validate);
        Assert.DoesNotContain("secret", error.ToString());
    }

    [Fact]
    public void RejectsMalformedMailSettingsAndInvalidTokens()
    {
        foreach (var settings in new[]
        {
            Channels with { SmtpHost = "https://example.test" }, Channels with { SmtpPort = 0 },
            Channels with { EmailFrom = "invalid" }, Channels with { SmtpUser = null },
            Channels with { EmailTo = "team@example.test\r\nBcc:other@example.test" },
            Channels with { WebhookToken = "test-token\r\n" }
        })
        {
            Assert.Throws<ReplicationException>(settings.Validate);
        }
        (Channels with { SmtpUser = null, SmtpPassword = null }).Validate();
    }

    [Fact]
    public void EmailIdentifiesTheIncidentAndReusesItsEventIdOnRetry()
    {
        var message = Recovery with { Pipeline = "Orders\r\nBcc: team@example.test" };
        using var first = NotificationSender.CreateMail(Channels, message);
        using var second = NotificationSender.CreateMail(Channels, message);
        Assert.Equal(2, first.To.Count);
        Assert.Empty(first.Bcc);
        Assert.DoesNotContain("\n", first.Subject);
        Assert.Contains(message.Transition, first.Subject);
        Assert.Contains(message.IncidentId.ToString("D"), first.Body);
        Assert.Contains(message.Detail, first.Body);
        Assert.Contains(message.EventId.ToString("N"), first.Headers["Message-ID"]);
        Assert.Equal(first.Headers["Message-ID"], second.Headers["Message-ID"]);
    }

    [Fact]
    public async Task WebhooksUseStableEventIdsAndNeverExposeUrlOrResponseOnFailure()
    {
        var message = Recovery;
        var handler = new Receiver();
        using var sender = new NotificationSender(handler);
        var token = TestContext.Current.CancellationToken;
        var error = await Assert.ThrowsAsync<ReplicationException>(() => sender.SendAsync(Channels, "Webhook", message, token));
        Assert.Equal("The webhook returned HTTP 307.", error.Message);
        Assert.Null(error.InnerException);
        Assert.Single(handler.Posts);
        await sender.SendAsync(Channels, "Webhook", message, token);
        Assert.Equal(2, handler.Posts.Count);
        foreach (var post in handler.Posts)
        {
            Assert.Equal(HttpMethod.Post, post.Method);
            Assert.Equal(message.EventId.ToString("D"), post.Key);
            Assert.Equal(message, post.Message);
            Assert.Equal("Bearer test-token", post.Authorization);
        }

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => sender.SendAsync(Channels, "Webhook", message, cancelled.Token));
        await Assert.ThrowsAsync<ReplicationException>(() => sender.SendAsync(new(), "Webhook", message, token));
        Assert.Equal(2, handler.Posts.Count);
    }

    private sealed class Receiver : HttpMessageHandler
    {
        public List<(HttpMethod Method, NotificationMessage? Message, string Key, string? Authorization)> Posts { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            var body = await request.Content!.ReadFromJsonAsync<NotificationMessage>(token);
            Posts.Add((request.Method, body, request.Headers.GetValues("Idempotency-Key").Single(),
                request.Headers.Authorization?.ToString()));
            return new HttpResponseMessage(Posts.Count == 1 ? HttpStatusCode.TemporaryRedirect : HttpStatusCode.NoContent)
            {
                Content = new StringContent("private response"), ReasonPhrase = "private reason"
            };
        }
    }
}
