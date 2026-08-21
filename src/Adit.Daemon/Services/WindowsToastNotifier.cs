using System.Collections.Concurrent;
using System.Runtime.Versioning;
using System.Security;
using System.Text;
using Adit.Core.Models;
using Adit.Daemon.Interop;
using Microsoft.Win32;
using Windows.Data.Xml.Dom;
using Windows.UI.Notifications;

namespace Adit.Daemon.Services;

/// <summary>
/// Mirrors ANCS notifications into the Windows notification centre.
/// </summary>
/// <remarks>
/// The daemon runs unpackaged, so Windows will not accept toasts until an AppUserModelID is
/// registered for it: a Start Menu shortcut carrying System.AppUserModel.ID, plus an
/// HKCU AppUserModelId key supplying the display name. Registration happens once, lazily, on
/// the first toast. Every public method swallows its failures -- a notification that cannot be
/// surfaced must never take down the ANCS pipeline that produced it.
/// </remarks>
[SupportedOSPlatform("windows10.0.19041.0")]
public sealed class WindowsToastNotifier
{
    public const string Aumid = "Adit.Daemon";

    private const string ToastGroup = "adit-ancs";
    private const string DisplayName = "Adit";

    private static readonly IReadOnlyDictionary<string, string> KnownAppNames =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["com.apple.MobileSMS"] = "Messages",
            ["com.apple.mobilephone"] = "Phone",
            ["com.apple.mobilemail"] = "Mail",
            ["com.apple.mobilecal"] = "Calendar",
            ["com.apple.facetime"] = "FaceTime",
            ["com.apple.reminders"] = "Reminders",
            ["com.apple.Passbook"] = "Wallet",
            ["com.apple.Home"] = "Home",
            ["com.apple.news"] = "News",
            ["com.apple.podcasts"] = "Podcasts",
            ["net.whatsapp.WhatsApp"] = "WhatsApp",
            ["com.burbn.instagram"] = "Instagram",
            ["com.toyopagroup.picaboo"] = "Snapchat",
            ["ph.telegra.Telegraph"] = "Telegram",
            ["com.hammerandchisel.discord"] = "Discord",
            ["com.tinyspeck.chatlyio"] = "Slack",
            ["com.google.Gmail"] = "Gmail",
            ["com.spotify.client"] = "Spotify",
            ["com.atebits.Tweetie2"] = "X",
            ["com.zhiliaoapp.musically"] = "TikTok",
            ["com.facebook.Messenger"] = "Messenger",
            ["com.reddit.Reddit"] = "Reddit",
            ["com.microsoft.Office.Outlook"] = "Outlook",
            ["com.microsoft.skype.teams"] = "Teams"
        };

    private readonly ILogger<WindowsToastNotifier> logger;
    private readonly DaemonOptions options;
    private readonly Lazy<ToastNotifier?> notifier;

    // Holds a strong reference to every toast still on screen. Without it the ToastNotification
    // is collectable and its Dismissed event never reaches us.
    private readonly ConcurrentDictionary<string, ToastNotification> liveToasts = new();

    /// <summary>
    /// Raised when the user actively dismisses a toast, so the notification can be cleared on the
    /// phone as well. Not raised when a toast merely times out into the notification centre.
    /// </summary>
    public event Action<uint>? DismissedByUser;

    public WindowsToastNotifier(ILogger<WindowsToastNotifier> logger, DaemonOptions options)
    {
        this.logger = logger;
        this.options = options;
        notifier = new Lazy<ToastNotifier?>(CreateNotifier, LazyThreadSafetyMode.ExecutionAndPublication);
    }

    public bool IsEnabled => options.EnableWindowsToasts;

    /// <summary>
    /// Raises a Windows toast for an inbound ANCS notification. Pre-existing notifications
    /// replayed when the ANCS link comes up are skipped, as are modifications to a
    /// notification already on screen.
    /// </summary>
    public void Show(NotificationRecord notification, string? sessionId = null)
    {
        if (!IsEnabled || !ShouldToast(notification))
        {
            return;
        }

        try
        {
            if (notifier.Value is not { } toastNotifier)
            {
                return;
            }

            var document = new XmlDocument();
            document.LoadXml(BuildToastXml(notification));

            // A toast Windows will not display never raises Dismissed, so registering before the
            // Show would leak the entry forever -- guaranteed once notifications are turned off
            // for Adit in Windows Settings, where Show succeeds silently and displays nothing.
            if (toastNotifier.Setting != NotificationSetting.Enabled)
            {
                logger.LogDebug(
                    "Windows is not accepting toasts from Adit ({Setting}); skipping notification {NotificationUid}.",
                    toastNotifier.Setting,
                    notification.NotificationUid);
                return;
            }

            var key = BuildKey(notification.NotificationUid, sessionId);
            var toast = new ToastNotification(document)
            {
                Tag = key,
                Group = ToastGroup
            };

            var uid = notification.NotificationUid;
            toast.Dismissed += (_, args) => OnToastDismissed(key, uid, toast, args.Reason);

            toastNotifier.Show(toast);
            liveToasts[key] = toast;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Failed to raise Windows toast for notification {NotificationUid}.",
                notification.NotificationUid);
        }
    }

    /// <summary>
    /// Withdraws the toast for a notification the iPhone has dismissed, so clearing a
    /// notification on the phone clears it from the Windows notification centre too.
    /// </summary>
    public void Remove(uint notificationUid, string? sessionId = null)
    {
        if (!IsEnabled)
        {
            return;
        }

        var key = BuildKey(notificationUid, sessionId);
        liveToasts.TryRemove(key, out _);

        try
        {
            ToastNotificationManager.History.Remove(key, ToastGroup, Aumid);
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "Failed to withdraw Windows toast for notification {NotificationUid}.",
                notificationUid);
        }
    }

    private void OnToastDismissed(
        string key,
        uint notificationUid,
        ToastNotification toast,
        ToastDismissalReason reason)
    {
        // Instance-checked so a late handler for a superseded toast cannot evict the live entry
        // that replaced it.
        ((ICollection<KeyValuePair<string, ToastNotification>>)liveToasts)
            .Remove(new KeyValuePair<string, ToastNotification>(key, toast));

        // TimedOut means the toast rolled into the notification centre and the user has not acted
        // on it; ApplicationHidden means we withdrew it ourselves, which is what happens when the
        // phone clears it first. Neither is a decision to dismiss, so only UserCanceled travels
        // back to the phone.
        if (reason != ToastDismissalReason.UserCanceled)
        {
            return;
        }

        try
        {
            DismissedByUser?.Invoke(notificationUid);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Reverse-clear handler failed for notification {NotificationUid}.", notificationUid);
        }
    }

    public static bool ShouldToast(NotificationRecord notification)
    {
        // A fresh ANCS link replays everything already sitting on the phone. Toasting that
        // burst would bury the user under notifications they have already seen.
        if (notification.EventFlags.HasFlag(NotificationEventFlags.PreExisting))
        {
            return false;
        }

        return notification.EventKind == NotificationEventKind.Added;
    }

    public static string BuildToastXml(NotificationRecord notification)
    {
        var appName = FriendlyAppName(notification.AppIdentifier);
        var title = FirstNonBlank(notification.Title, appName, "iPhone");
        var body = FirstNonBlank(notification.Message, notification.Subtitle);
        var urgent = notification.EventFlags.HasFlag(NotificationEventFlags.Important)
            || notification.Category == NotificationCategory.IncomingCall;

        var builder = new StringBuilder();
        builder.Append(urgent ? "<toast scenario=\"urgent\">" : "<toast>");
        builder.Append("<visual><binding template=\"ToastGeneric\">");
        builder.Append("<text>").Append(SecurityElement.Escape(title)).Append("</text>");

        if (!string.IsNullOrWhiteSpace(body))
        {
            builder.Append("<text>").Append(SecurityElement.Escape(body)).Append("</text>");
        }

        // Subtitle carries the group-chat context ("To you, mom, dad") when Message already
        // holds the body, so it is worth surfacing as attribution alongside the app name.
        var attribution = !string.IsNullOrWhiteSpace(notification.Message)
            && !string.IsNullOrWhiteSpace(notification.Subtitle)
                ? $"{appName} · {notification.Subtitle}"
                : appName;

        if (!string.IsNullOrWhiteSpace(attribution))
        {
            builder
                .Append("<text placement=\"attribution\">")
                .Append(SecurityElement.Escape(attribution))
                .Append("</text>");
        }

        builder.Append("</binding></visual>");

        if (notification.EventFlags.HasFlag(NotificationEventFlags.Silent))
        {
            builder.Append("<audio silent=\"true\" />");
        }

        builder.Append("</toast>");
        return builder.ToString();
    }

    /// <summary>
    /// Turns an iOS bundle identifier into something a person would recognise, falling back to
    /// the last dotted segment for apps that are not in the known list.
    /// </summary>
    public static string FriendlyAppName(string? appIdentifier)
    {
        if (string.IsNullOrWhiteSpace(appIdentifier))
        {
            return "iPhone";
        }

        appIdentifier = appIdentifier.Trim();
        if (KnownAppNames.TryGetValue(appIdentifier, out var known))
        {
            return known;
        }

        var lastSegment = appIdentifier.Split('.', StringSplitOptions.RemoveEmptyEntries) is { Length: > 0 } segments
            ? segments[^1]
            : appIdentifier;

        return string.IsNullOrWhiteSpace(lastSegment) ? appIdentifier : lastSegment;
    }

    /// <summary>
    /// Identity for one toast, used as both its tag and its tracking key.
    /// </summary>
    /// <remarks>
    /// iOS recycles ANCS notification uids -- which is why ancs_observations is keyed on
    /// (device, session, uid). A bare uid here would let a toast from before a phone reboot
    /// replace an unrelated current one in the notification centre, and let its stale dismissal
    /// clear the wrong notification on the phone. Tags are capped at 64 characters, so the
    /// session is truncated.
    /// </remarks>
    private static string BuildKey(uint notificationUid, string? sessionId)
    {
        var uid = notificationUid.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (string.IsNullOrWhiteSpace(sessionId))
        {
            return uid;
        }

        var session = sessionId.Length <= 32 ? sessionId : sessionId[..32];
        return $"{session}:{uid}";
    }

    /// <summary>Drops all tracked toasts, for when the ANCS link restarts and uids may reset.</summary>
    public void Forget()
    {
        liveToasts.Clear();
    }

    private static string? FirstNonBlank(params string?[] candidates)
    {
        return candidates.FirstOrDefault(candidate => !string.IsNullOrWhiteSpace(candidate))?.Trim();
    }

    private ToastNotifier? CreateNotifier()
    {
        try
        {
            EnsureAumidRegistered();
            return ToastNotificationManager.CreateToastNotifier(Aumid);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Windows toast notifications are unavailable; notifications will still be served over the API.");
            return null;
        }
    }

    private void EnsureAumidRegistered()
    {
        using (var key = Registry.CurrentUser.CreateSubKey($@"SOFTWARE\Classes\AppUserModelId\{Aumid}"))
        {
            key?.SetValue("DisplayName", DisplayName, RegistryValueKind.String);

            // Without an icon Windows falls back to a generic placeholder on every toast and in
            // the notification settings list.
            var iconPath = Path.Combine(AppContext.BaseDirectory, "Resources", "toast-icon.png");
            if (File.Exists(iconPath))
            {
                key?.SetValue("IconUri", iconPath, RegistryValueKind.String);
            }
        }

        var shortcutPath = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData),
            "Microsoft",
            "Windows",
            "Start Menu",
            "Programs",
            $"{DisplayName}.lnk");

        if (File.Exists(shortcutPath))
        {
            return;
        }

        var targetPath = Environment.ProcessPath;
        if (string.IsNullOrWhiteSpace(targetPath) || !File.Exists(targetPath))
        {
            logger.LogWarning(
                "Could not resolve the daemon executable path, so the Start Menu shortcut Windows "
                + "needs for unpackaged toasts was not created.");
            return;
        }

        ShellLinkAumid.CreateShortcut(
            shortcutPath,
            targetPath,
            arguments: "serve",
            Aumid,
            description: "Adit iPhone bridge");

        logger.LogInformation(
            "Registered AppUserModelID '{Aumid}' for Windows toasts via {ShortcutPath}.",
            Aumid,
            shortcutPath);
    }
}
