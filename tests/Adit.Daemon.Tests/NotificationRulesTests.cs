using Adit.Core.Models;
using Adit.Daemon.Services;

namespace Adit.Daemon.Tests;

/// <summary>
/// Exercises the per-app rule registry and the notification history log against a real SQLite
/// file, since both are almost entirely SQL behaviour.
/// </summary>
public sealed class NotificationRulesTests : IAsyncLifetime
{
    private const string DeviceId = "classic-1";

    private string tempRoot = string.Empty;
    private SqliteCacheStore store = null!;

    public async Task InitializeAsync()
    {
        tempRoot = Path.Combine(Path.GetTempPath(), $"adit-rules-tests-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        store = new SqliteCacheStore(
            new DaemonOptions
            {
                DatabasePath = Path.Combine(tempRoot, "adit.db"),
                EncryptDatabaseAtRest = false
            });
        await store.InitializeAsync(CancellationToken.None);
    }

    public Task DisposeAsync()
    {
        try
        {
            Directory.Delete(tempRoot, true);
        }
        catch
        {
        }

        return Task.CompletedTask;
    }

    [Fact]
    public async Task RegisterNotificationApp_DefaultsToAllow()
    {
        var level = await store.RegisterNotificationAppAsync(
            "com.apple.MobileSMS",
            "Messages",
            CancellationToken.None);

        Assert.Equal(NotificationRuleLevel.Allow, level);
    }

    [Fact]
    public async Task RegisterNotificationApp_AccumulatesCountsAcrossNotifications()
    {
        for (var i = 0; i < 3; i++)
        {
            await store.RegisterNotificationAppAsync("com.apple.MobileSMS", "Messages", CancellationToken.None);
        }

        var app = Assert.Single(await store.GetNotificationAppsAsync(CancellationToken.None));

        Assert.Equal("com.apple.MobileSMS", app.AppIdentifier);
        Assert.Equal("Messages", app.DisplayName);
        Assert.Equal(3, app.NotificationCount);
    }

    [Fact]
    public async Task SetNotificationRule_IsReturnedOnTheNextNotification()
    {
        await store.RegisterNotificationAppAsync("com.burbn.instagram", "Instagram", CancellationToken.None);

        Assert.True(
            await store.SetNotificationRuleAsync(
                "com.burbn.instagram",
                NotificationRuleLevel.Block,
                CancellationToken.None));

        var level = await store.RegisterNotificationAppAsync(
            "com.burbn.instagram",
            "Instagram",
            CancellationToken.None);

        Assert.Equal(NotificationRuleLevel.Block, level);
    }

    [Fact]
    public async Task SetNotificationRule_SurvivesFurtherNotifications()
    {
        // Registration upserts on every notification, so the rule must not be clobbered by the
        // display-name refresh that upsert performs.
        await store.RegisterNotificationAppAsync("com.apple.mobilemail", "Mail", CancellationToken.None);
        await store.SetNotificationRuleAsync("com.apple.mobilemail", NotificationRuleLevel.Quiet, CancellationToken.None);

        await store.RegisterNotificationAppAsync("com.apple.mobilemail", "Mail", CancellationToken.None);
        await store.RegisterNotificationAppAsync("com.apple.mobilemail", "Mail", CancellationToken.None);

        var app = Assert.Single(await store.GetNotificationAppsAsync(CancellationToken.None));

        Assert.Equal(NotificationRuleLevel.Quiet, app.Level);
        Assert.Equal(3, app.NotificationCount);
    }

    [Fact]
    public async Task SetNotificationRule_RejectsAnAppThatHasNeverNotified()
    {
        // ANCS only reveals a bundle identifier once the app has sent something, so there is no
        // way to validate an identifier that has never been seen.
        Assert.False(
            await store.SetNotificationRuleAsync(
                "com.example.never-seen",
                NotificationRuleLevel.Block,
                CancellationToken.None));
    }

    [Fact]
    public async Task NotificationHistory_IsAppendOnlyAcrossRecycledUids()
    {
        // iOS reuses ANCS notification uids, which is precisely why the notifications table
        // cannot serve as history: it is keyed on that uid and would overwrite the first entry.
        await store.AppendNotificationHistoryAsync(
            DeviceId,
            Notification(uid: 7, message: "first"),
            "Messages",
            NotificationRuleLevel.Allow,
            CancellationToken.None);
        await store.AppendNotificationHistoryAsync(
            DeviceId,
            Notification(uid: 7, message: "second"),
            "Messages",
            NotificationRuleLevel.Allow,
            CancellationToken.None);

        var history = await store.GetNotificationHistoryAsync(null, 50, CancellationToken.None);

        Assert.Equal(2, history.Count);
        Assert.Contains(history, entry => entry.Message == "first");
        Assert.Contains(history, entry => entry.Message == "second");
    }

    [Fact]
    public async Task NotificationHistory_RecordsSuppressedNotifications()
    {
        // The point of history is to show what was muted, so blocked traffic has to be captured.
        await store.AppendNotificationHistoryAsync(
            DeviceId,
            Notification(uid: 1, message: "blocked"),
            "Instagram",
            NotificationRuleLevel.Block,
            CancellationToken.None);

        var entry = Assert.Single(await store.GetNotificationHistoryAsync(null, 50, CancellationToken.None));

        Assert.Equal(NotificationRuleLevel.Block, entry.Level);
    }

    [Fact]
    public async Task NotificationHistory_FiltersByApp()
    {
        await store.AppendNotificationHistoryAsync(
            DeviceId, Notification(uid: 1, appIdentifier: "com.apple.MobileSMS"), "Messages",
            NotificationRuleLevel.Allow, CancellationToken.None);
        await store.AppendNotificationHistoryAsync(
            DeviceId, Notification(uid: 2, appIdentifier: "com.burbn.instagram"), "Instagram",
            NotificationRuleLevel.Allow, CancellationToken.None);

        var history = await store.GetNotificationHistoryAsync("com.burbn.instagram", 50, CancellationToken.None);

        var entry = Assert.Single(history);
        Assert.Equal("com.burbn.instagram", entry.AppIdentifier);
    }

    [Fact]
    public async Task PruneNotificationHistory_RemovesOnlyEntriesPastRetention()
    {
        await store.AppendNotificationHistoryAsync(
            DeviceId,
            Notification(uid: 1, message: "old", receivedAt: DateTimeOffset.UtcNow.AddDays(-40)),
            "Messages",
            NotificationRuleLevel.Allow,
            CancellationToken.None);
        await store.AppendNotificationHistoryAsync(
            DeviceId,
            Notification(uid: 2, message: "recent"),
            "Messages",
            NotificationRuleLevel.Allow,
            CancellationToken.None);

        var removed = await store.PruneNotificationHistoryAsync(TimeSpan.FromDays(30), CancellationToken.None);

        Assert.Equal(1, removed);
        var entry = Assert.Single(await store.GetNotificationHistoryAsync(null, 50, CancellationToken.None));
        Assert.Equal("recent", entry.Message);
    }

    [Fact]
    public async Task GetNotificationRule_ReadsWithoutRecordingASighting()
    {
        // The PreExisting replay on every ANCS reconnect has to be filtered by the rule, but must
        // not count as new traffic -- otherwise a flaky link inflates every app's tally.
        await store.RegisterNotificationAppAsync("com.apple.MobileSMS", "Messages", CancellationToken.None);
        await store.SetNotificationRuleAsync("com.apple.MobileSMS", NotificationRuleLevel.Quiet, CancellationToken.None);

        for (var i = 0; i < 5; i++)
        {
            Assert.Equal(
                NotificationRuleLevel.Quiet,
                await store.GetNotificationRuleAsync("com.apple.MobileSMS", CancellationToken.None));
        }

        var app = Assert.Single(await store.GetNotificationAppsAsync(CancellationToken.None));
        Assert.Equal(1, app.NotificationCount);
    }

    [Fact]
    public async Task GetNotificationRule_DefaultsToAllowForAnUnknownApp()
    {
        Assert.Equal(
            NotificationRuleLevel.Allow,
            await store.GetNotificationRuleAsync("com.example.unseen", CancellationToken.None));
    }

    private static NotificationRecord Notification(
        uint uid,
        string? appIdentifier = "com.apple.MobileSMS",
        string? message = "Need milk",
        DateTimeOffset? receivedAt = null)
    {
        return new NotificationRecord(
            NotificationUid: uid,
            EventKind: NotificationEventKind.Added,
            EventFlags: NotificationEventFlags.None,
            Category: NotificationCategory.Social,
            CategoryCount: 1,
            ReceivedAtUtc: receivedAt ?? DateTimeOffset.UtcNow,
            AppIdentifier: appIdentifier,
            Title: "Mom",
            Subtitle: null,
            Message: message,
            MessageSize: null,
            Date: null,
            PositiveActionLabel: null,
            NegativeActionLabel: null,
            Attributes: new Dictionary<string, string>());
    }
}
