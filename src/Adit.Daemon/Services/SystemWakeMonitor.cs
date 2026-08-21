using System.Runtime.Versioning;
using Microsoft.Extensions.Hosting;
using Microsoft.Win32;

namespace Adit.Daemon.Services;

/// <summary>
/// Forces a sync when the machine wakes or the desktop is unlocked.
/// </summary>
/// <remarks>
/// Bluetooth links do not survive suspend, and Windows does not always tear them down cleanly
/// on the way back up. Without this the daemon waits for its periodic timer to notice, leaving a
/// gap of up to <see cref="DaemonOptions.SyncIntervalSeconds"/> right after resume -- which is
/// exactly the window users notice, because it is when they sit back down at the machine.
/// </remarks>
[SupportedOSPlatform("windows")]
public sealed class SystemWakeMonitor : IHostedService
{
    // Resume and unlock frequently arrive together; one sync covers both.
    private static readonly TimeSpan TriggerThrottle = TimeSpan.FromSeconds(5);

    private readonly ILogger<SystemWakeMonitor> logger;
    private readonly DeviceSyncService deviceSyncService;
    private readonly object gate = new();
    private DateTimeOffset lastTriggerUtc = DateTimeOffset.MinValue;

    public SystemWakeMonitor(ILogger<SystemWakeMonitor> logger, DeviceSyncService deviceSyncService)
    {
        this.logger = logger;
        this.deviceSyncService = deviceSyncService;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        try
        {
            SystemEvents.PowerModeChanged += OnPowerModeChanged;
            SystemEvents.SessionSwitch += OnSessionSwitch;
        }
        catch (Exception exception)
        {
            // SystemEvents needs a message pump it cannot always establish, for instance in a
            // session with no window station. Losing the hook costs responsiveness, not
            // correctness -- the periodic sync still recovers the link.
            logger.LogWarning(exception, "Could not subscribe to system power or session events.");
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            SystemEvents.PowerModeChanged -= OnPowerModeChanged;
            SystemEvents.SessionSwitch -= OnSessionSwitch;
        }
        catch (Exception exception)
        {
            logger.LogDebug(exception, "Failed to unsubscribe from system events.");
        }

        return Task.CompletedTask;
    }

    private void OnPowerModeChanged(object sender, PowerModeChangedEventArgs e)
    {
        if (e.Mode == PowerModes.Resume)
        {
            Trigger("system_resume");
        }
    }

    private void OnSessionSwitch(object sender, SessionSwitchEventArgs e)
    {
        if (e.Reason is SessionSwitchReason.SessionUnlock or SessionSwitchReason.ConsoleConnect)
        {
            Trigger("session_unlock");
        }
    }

    /// <summary>
    /// These handlers run on the shared SystemEvents thread, so this only enqueues: blocking here
    /// would stall every other consumer of that thread.
    /// </summary>
    private void Trigger(string reason)
    {
        lock (gate)
        {
            var now = DateTimeOffset.UtcNow;
            if (now - lastTriggerUtc < TriggerThrottle)
            {
                return;
            }

            lastTriggerUtc = now;
        }

        logger.LogInformation("Requesting sync after {Reason}.", reason);
        deviceSyncService.RequestSync(reason);
    }
}
