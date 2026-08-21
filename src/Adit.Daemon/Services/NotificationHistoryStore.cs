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

            await PruneIfDueAsync(cancellationToken);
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

    public Task<int> ClearAsync(CancellationToken cancellationToken)
    {
        return cacheStore.ClearNotificationHistoryAsync(cancellationToken);
    }

    /// <summary>
    /// Prunes at most once an hour. Pruning on every notification would put a table scan in the
    /// delivery path for no benefit, since the retention window is measured in days.
    /// </summary>
    private async Task PruneIfDueAsync(CancellationToken cancellationToken)
    {
        var now = DateTimeOffset.UtcNow;
        if (now - lastPrunedUtc < TimeSpan.FromHours(1))
        {
            return;
        }

        lastPrunedUtc = now;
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
