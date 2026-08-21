using System.Xml.Linq;
using Adit.Core.Models;
using Adit.Daemon.Services;

namespace Adit.Daemon.Tests;

public sealed class WindowsToastNotifierTests
{
    [Fact]
    public void ShouldToast_SkipsPreExistingReplay()
    {
        // A fresh ANCS link replays everything already on the phone; toasting it would bury
        // the user under notifications they have already seen.
        var notification = Notification(flags: NotificationEventFlags.PreExisting);

        Assert.False(WindowsToastNotifier.ShouldToast(notification));
    }

    [Theory]
    [InlineData(NotificationEventKind.Modified)]
    [InlineData(NotificationEventKind.Removed)]
    public void ShouldToast_OnlyRaisesForAddedNotifications(NotificationEventKind kind)
    {
        Assert.False(WindowsToastNotifier.ShouldToast(Notification(kind: kind)));
    }

    [Fact]
    public void ShouldToast_RaisesForNewNotification()
    {
        Assert.True(WindowsToastNotifier.ShouldToast(Notification()));
    }

    [Fact]
    public void BuildToastXml_UsesTitleAndBody()
    {
        var xml = XDocument.Parse(
            WindowsToastNotifier.BuildToastXml(
                Notification(title: "Mom", message: "Need milk")));

        var texts = xml.Descendants("text").Select(element => element.Value).ToArray();

        Assert.Equal("Mom", texts[0]);
        Assert.Equal("Need milk", texts[1]);
    }

    [Fact]
    public void BuildToastXml_EscapesMarkupInNotificationText()
    {
        // Notification text is attacker-influenced (anyone who can message the phone), and the
        // toast payload is XML, so a raw '<' would corrupt the document or inject elements.
        var xml = WindowsToastNotifier.BuildToastXml(
            Notification(title: "a<b>c", message: "x & y \"z\""));

        Assert.DoesNotContain("<b>", xml, StringComparison.Ordinal);

        var parsed = XDocument.Parse(xml);
        var texts = parsed.Descendants("text").Select(element => element.Value).ToArray();

        Assert.Equal("a<b>c", texts[0]);
        Assert.Equal("x & y \"z\"", texts[1]);
    }

    [Fact]
    public void BuildToastXml_AttributesGroupContextAlongsideAppName()
    {
        var xml = XDocument.Parse(
            WindowsToastNotifier.BuildToastXml(
                Notification(
                    appIdentifier: "com.apple.MobileSMS",
                    title: "grandma",
                    subtitle: "To you, mom, dad",
                    message: "Teehee")));

        var attribution = xml
            .Descendants("text")
            .Single(element => (string?)element.Attribute("placement") == "attribution")
            .Value;

        Assert.Equal("Messages · To you, mom, dad", attribution);
    }

    [Fact]
    public void BuildToastXml_FallsBackToSubtitleWhenMessageIsMissing()
    {
        var xml = XDocument.Parse(
            WindowsToastNotifier.BuildToastXml(
                Notification(title: "Calendar", subtitle: "Standup in 5 minutes", message: null)));

        var texts = xml.Descendants("text").Select(element => element.Value).ToArray();

        Assert.Equal("Standup in 5 minutes", texts[1]);
    }

    [Fact]
    public void BuildToastXml_MarksIncomingCallsUrgent()
    {
        var xml = XDocument.Parse(
            WindowsToastNotifier.BuildToastXml(
                Notification(category: NotificationCategory.IncomingCall)));

        Assert.Equal("urgent", (string?)xml.Root!.Attribute("scenario"));
    }

    [Fact]
    public void BuildToastXml_LeavesOrdinaryNotificationsUnscoped()
    {
        var xml = XDocument.Parse(WindowsToastNotifier.BuildToastXml(Notification()));

        Assert.Null(xml.Root!.Attribute("scenario"));
    }

    [Fact]
    public void BuildToastXml_SilencesAudioWhenIosMarkedTheNotificationSilent()
    {
        var xml = XDocument.Parse(
            WindowsToastNotifier.BuildToastXml(
                Notification(flags: NotificationEventFlags.Silent)));

        var audio = xml.Descendants("audio").Single();

        Assert.Equal("true", (string?)audio.Attribute("silent"));
    }

    [Theory]
    [InlineData("com.apple.MobileSMS", "Messages")]
    [InlineData("com.apple.mobilephone", "Phone")]
    [InlineData("net.whatsapp.WhatsApp", "WhatsApp")]
    public void FriendlyAppName_MapsKnownBundleIdentifiers(string bundleId, string expected)
    {
        Assert.Equal(expected, WindowsToastNotifier.FriendlyAppName(bundleId));
    }

    [Fact]
    public void FriendlyAppName_FallsBackToTrailingSegment()
    {
        Assert.Equal("SomeApp", WindowsToastNotifier.FriendlyAppName("com.example.SomeApp"));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void FriendlyAppName_FallsBackToDeviceNameWhenIdentifierIsMissing(string? bundleId)
    {
        Assert.Equal("iPhone", WindowsToastNotifier.FriendlyAppName(bundleId));
    }

    private static NotificationRecord Notification(
        NotificationEventKind kind = NotificationEventKind.Added,
        NotificationEventFlags flags = NotificationEventFlags.None,
        NotificationCategory category = NotificationCategory.Social,
        string? appIdentifier = "com.apple.MobileSMS",
        string? title = "Mom",
        string? subtitle = null,
        string? message = "Need milk")
    {
        return new NotificationRecord(
            NotificationUid: 41,
            EventKind: kind,
            EventFlags: flags,
            Category: category,
            CategoryCount: 1,
            ReceivedAtUtc: DateTimeOffset.UnixEpoch,
            AppIdentifier: appIdentifier,
            Title: title,
            Subtitle: subtitle,
            Message: message,
            MessageSize: null,
            Date: null,
            PositiveActionLabel: null,
            NegativeActionLabel: null,
            Attributes: new Dictionary<string, string>());
    }
}
