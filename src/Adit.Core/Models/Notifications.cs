namespace Adit.Core.Models;

public enum NotificationEventKind
{
    Added = 0,
    Modified = 1,
    Removed = 2
}

[Flags]
public enum NotificationEventFlags
{
    None = 0,
    Silent = 1,
    Important = 2,
    PreExisting = 4,
    PositiveAction = 8,
    NegativeAction = 16
}

public enum NotificationCategory
{
    Other = 0,
    IncomingCall = 1,
    MissedCall = 2,
    VoiceMail = 3,
    Social = 4,
    Schedule = 5,
    Email = 6,
    News = 7,
    HealthAndFitness = 8,
    BusinessAndFinance = 9,
    Location = 10,
    Entertainment = 11
}

public enum NotificationAction
{
    Positive = 0,
    Negative = 1
}

public sealed record NotificationRecord(
    uint NotificationUid,
    NotificationEventKind EventKind,
    NotificationEventFlags EventFlags,
    NotificationCategory Category,
    byte CategoryCount,
    DateTimeOffset ReceivedAtUtc,
    string? AppIdentifier,
    string? Title,
    string? Subtitle,
    string? Message,
    string? MessageSize,
    string? Date,
    string? PositiveActionLabel,
    string? NegativeActionLabel,
    IReadOnlyDictionary<string, string> Attributes);

public sealed record StoredNotificationRecord(
    string DeviceId,
    bool IsActive,
    DateTimeOffset UpdatedAtUtc,
    DateTimeOffset? RemovedAtUtc,
    NotificationRecord Notification);

/// <summary>
/// How much of a given iOS app's notification traffic Adit lets through.
/// </summary>
public enum NotificationRuleLevel
{
    /// <summary>Stored, streamed to API clients, and raised as a Windows toast.</summary>
    Allow = 0,

    /// <summary>Stored and streamed, but never toasted.</summary>
    Quiet = 1,

    /// <summary>Dropped on arrival: not stored, not streamed, not toasted.</summary>
    Block = 2
}

/// <summary>
/// An iOS app Adit has seen at least one notification from.
/// </summary>
/// <remarks>
/// ANCS never enumerates installed apps; it only reveals a bundle identifier when that app
/// sends something. The registry is therefore learned rather than configured, and an app has
/// to notify once before a rule can be set against it.
/// </remarks>
public sealed record NotificationAppRecord(
    string AppIdentifier,
    string DisplayName,
    NotificationRuleLevel Level,
    DateTimeOffset FirstSeenUtc,
    DateTimeOffset LastSeenUtc,
    long NotificationCount);

/// <summary>
/// One durably recorded notification, including ones a rule suppressed.
/// </summary>
public sealed record NotificationHistoryRecord(
    long Id,
    string DeviceId,
    uint NotificationUid,
    DateTimeOffset ReceivedAtUtc,
    string? AppIdentifier,
    string? AppDisplayName,
    string Category,
    NotificationRuleLevel Level,
    string? Title,
    string? Subtitle,
    string? Message);
