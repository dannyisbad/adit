using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

namespace Adit.Daemon.Tests;

public sealed class NotificationRulesApiTests : IClassFixture<DaemonApiTestFactory>
{
    private readonly HttpClient client;

    public NotificationRulesApiTests(DaemonApiTestFactory factory)
    {
        client = factory.CreateClient();
    }

    [Fact]
    public async Task GetNotificationApps_ReturnsTheLearnedRegistry()
    {
        var response = await client.GetAsync("/v1/notifications/apps");

        response.EnsureSuccessStatusCode();
        var payload = await ReadJsonAsync(response);

        Assert.True(payload.TryGetProperty("count", out _));
        Assert.Equal(JsonValueKind.Array, payload.GetProperty("apps").ValueKind);
    }

    [Fact]
    public async Task SetRule_RejectsAnUnknownLevel()
    {
        var response = await client.PutAsJsonAsync(
            "/v1/notifications/apps/com.apple.MobileSMS/rule",
            new { level = "sometimes" });

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task SetRule_RejectsAnAppThatHasNeverNotified()
    {
        var response = await client.PutAsJsonAsync(
            "/v1/notifications/apps/com.example.never-seen/rule",
            new { level = "block" });

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);

        // The error should point at how to discover valid identifiers, since they can only be
        // learned from notifications that have already arrived.
        var payload = await ReadJsonAsync(response);
        Assert.Equal("/v1/notifications/apps", payload.GetProperty("apps").GetString());
    }

    [Fact]
    public async Task GetHistory_ReportsDisabledWithoutLeakingAnEmptyListAsFact()
    {
        var response = await client.GetAsync("/v1/notifications/history");

        response.EnsureSuccessStatusCode();
        var payload = await ReadJsonAsync(response);

        // Default is off, and the response has to say so: an empty array alone would read as
        // "nothing was ever notified" rather than "nothing is being recorded".
        Assert.False(payload.GetProperty("enabled").GetBoolean());
        Assert.Contains("ADIT_ENABLE_NOTIFICATION_HISTORY", payload.GetProperty("hint").GetString());
    }

    [Fact]
    public async Task NotificationEndpoints_AreAdvertisedInDiscovery()
    {
        var response = await client.GetAsync("/v1/info");
        response.EnsureSuccessStatusCode();
        var payload = await ReadJsonAsync(response);

        var endpoints = payload
            .GetProperty("endpoints")
            .EnumerateArray()
            .Select(item => item.GetString())
            .ToArray();

        Assert.Contains("GET /v1/notifications/apps", endpoints);
        Assert.Contains("PUT /v1/notifications/apps/{appIdentifier}/rule", endpoints);
        Assert.Contains("GET /v1/notifications/history", endpoints);
    }

    private static async Task<JsonElement> ReadJsonAsync(HttpResponseMessage response)
    {
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return document.RootElement.Clone();
    }
}
