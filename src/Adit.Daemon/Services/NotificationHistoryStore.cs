using Adit.Core.Models;

namespace Adit.Daemon.Services;

/// <summary>
/// Opt-in durable log of every notification the daemon has seen, including ones a per-app rule
/// suppressed.
/// </summary>
/// <remarks>
/// Default off, and deliberately so: unlike the live notification cache, this keeps message
/// content indefinitely within its retention window, which is a meaningfully different privacy
/// posture. Enabling it is a decision the operator makes, not a default they inherit.
/// </remarks>
public sealed class NotificationHistoryStore
{
    private readonly ILogger<NotificationHistoryStore> logger;
    private readonly SqliteCacheStore cacheStore;
    private readonly DaemonOptions options;
    private static readonly TimeSpan PruneInterval = TimeSpan.FromHours(1);

    private readonly object pruneGate = new();
    private DateTimeOffset lastPrunedUtc = DateTimeOffset.MinValue;

    public NotificationHistoryStore(
        ILogger<NotificationHistoryStore> logger,
        SqliteCacheStore cacheStore,
        DaemonOptions options)
    {
        this.logger = logger;
        this.cacheStore = cacheStore;
        this.options = options;
    }

    public bool IsEnabled => options.EnableNotificationHistory;

    public TimeSpan Retention => TimeSpan.FromDays(options.NotificationHistoryRetentionDays);

    public async Task RecordAsync(
        string deviceId,
        NotificationRecord notification,
        NotificationRuleLevel level,
        CancellationToken cancellationToken)
    {
        if (!IsEnabled)
        {
            return;
        }

        try
        {
            await cacheStore.AppendNotificationHistoryAsync(
                deviceId,
                notification,
                WindowsToastNotifier.FriendlyAppName(notification.AppIdentifier),
                level,
                cancellationToken);

            await PruneAsync(cancellationToken);
        }
        catch (Exception exception)
        {
            // History is a convenience, not part of delivery. Losing a row must never cost the
            // user the notification itself.
            logger.LogWarning(exception, "Failed to record notification history.");
        }
    }

    public Task<IReadOnlyList<NotificationHistoryRecord>> GetAsync(
        string? appIdentifier,
        int limit,
        CancellationToken cancellationToken)
    {
        return IsEnabled
            ? cacheStore.GetNotificationHistoryAsync(appIdentifier, limit, cancellationToken)
            : Task.FromResult<IReadOnlyList<NotificationHistoryRecord>>([]);
    }

    /// <summary>
    /// Deliberately ignores <see cref="IsEnabled"/>, unlike every other method here: it is the
    /// operator's escape hatch, and refusing to clear a disabled log would strand its content.
    /// </summary>
    public Task<int> ClearAsync(CancellationToken cancellationToken)
    {
        return cacheStore.ClearNotificationHistoryAsync(cancellationToken);
    }

    /// <summary>
    /// Applies the retention window regardless of whether recording is currently on.
    /// </summary>
    /// <remarks>
    /// Pruning used to happen only on the write path, so turning history off froze retention:
    /// rows collected while it was enabled stayed on disk forever, past the stated window, with
    /// no code path left that would ever delete them. For a feature whose whole justification is
    /// its privacy posture, that is the wrong failure mode -- so this also runs at startup.
    /// </remarks>
    public async Task PruneAsync(CancellationToken cancellationToken)
    {
        var now = DateTimeOffset.UtcNow;
        lock (pruneGate)
        {
            if (now - lastPrunedUtc < PruneInterval)
            {
                return;
            }

            lastPrunedUtc = now;
        }

        var removed = await cacheStore.PruneNotificationHistoryAsync(Retention, cancellationToken);
        if (removed > 0)
        {
            logger.LogInformation(
                "Pruned {Removed} notification history entries older than {RetentionDays} days.",
                removed,
                options.NotificationHistoryRetentionDays);
        }
    }
}
