using System.Net.WebSockets;
using System.Net;
using System.Security.Cryptography;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using Adit.Core.Models;
using Adit.Core.Services;
using Adit.Core.Utilities;
using Adit.Daemon;
using Adit.Daemon.Services;
using Microsoft.Extensions.FileProviders;
using Microsoft.AspNetCore.HostFiltering;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Windows.Devices.Enumeration;
var eventJsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);
var daemonOptions = DaemonOptions.FromEnvironment();
var builderArgs = await DaemonCli.ResolveServerArgsOrHandleAsync(args, daemonOptions, CancellationToken.None);
if (builderArgs is null)
{
    return;
}

var builder = WebApplication.CreateBuilder(builderArgs);

builder.WebHost.ConfigureKestrel(options => ConfigureLoopbackBinding(options, daemonOptions.ListenUri));

// Enforced in code rather than left to appsettings.json alone. Host filtering is what stops a
// DNS-rebinding page reaching a loopback-bound daemon: the browser treats the rebound name as
// same-origin, so the Origin check cannot see it, and every GET endpoint would be readable.
builder.Services.PostConfigure<HostFilteringOptions>(
    options => options.AllowedHosts = ["localhost", "127.0.0.1", "[::1]"]);

// Request URLs are logged at Information by default, and /v1/ws and /v1/events accept
// ?access_token=. Without this the bearer token is printed to stdout on every connection.
builder.Logging.AddFilter("Microsoft.AspNetCore", LogLevel.Warning);
builder.Services.AddSingleton(daemonOptions);
builder.Services.AddSingleton<DeviceCatalog>();
builder.Services.AddSingleton<BluetoothPairingService>();
builder.Services.AddSingleton<AppleBleAddressResolver>();
builder.Services.AddSingleton<PhoneLinkProcessCatalog>();
builder.Services.AddSingleton<PhoneLinkProcessController>();
builder.Services.AddSingleton<PbapContactsService>();
builder.Services.AddSingleton<MapMessagingService>();
builder.Services.AddSingleton<MapRealtimeSession>();
builder.Services.AddSingleton<AncsSession>();
builder.Services.AddSingleton<ConversationSynthesizer>();
builder.Services.AddSingleton<SqliteCacheStore>();
builder.Services.AddSingleton<DeviceFusionCoordinator>();
builder.Services.AddSingleton<RuntimeStateService>();
builder.Services.AddSingleton<DaemonEventHub>();
builder.Services.AddSingleton<WindowsToastNotifier>();
builder.Services.AddSingleton<NotificationHistoryStore>();
builder.Services.AddSingleton<PhoneLinkEvictionPolicy>();
builder.Services.AddSingleton<LearnedThreadReranker>();
builder.Services.AddSingleton<DeviceSyncService>();
if (!daemonOptions.DisableBackgroundSync)
{
    builder.Services.AddHostedService(services => services.GetRequiredService<DeviceSyncService>());
    builder.Services.AddHostedService<SystemWakeMonitor>();
}

var app = builder.Build();
app.UseWebSockets();

var uiPath = NormalizeHostedPath(Path.Combine(AppContext.BaseDirectory, "wwwroot"));
var hasUi = Directory.Exists(uiPath);

app.Use(async (context, next) =>
{
    if (RequiresTrustedBrowserOrigin(context) && IsBrowserRequest(context) && !IsTrustedBrowserRequest(context, daemonOptions.ListenUri))
    {
        await WriteErrorResponseAsync(context, StatusCodes.Status403Forbidden, "Untrusted browser origin.");
        return;
    }

    if (RequiresDaemonAccessToken(context, hasUi)
        && daemonOptions.HasAuthToken
        && !HasValidDaemonAccessToken(context, daemonOptions.AuthToken!))
    {
        context.Response.Headers.WWWAuthenticate = "Bearer realm=\"adit\"";
        await WriteErrorResponseAsync(context, StatusCodes.Status401Unauthorized, "Bearer token required.");
        return;
    }

    await next();
});

if (Directory.Exists(uiPath))
{
    app.UseStaticFiles(new StaticFileOptions
    {
        FileProvider = new PhysicalFileProvider(uiPath)
    });
}

var publicEndpoints = new List<string>
{
    "GET /v1/status",
    "GET /v1/runtime",
    "GET /v1/capabilities",
    "GET /v1/doctor",
    "GET /v1/thread-chooser/status",
    "GET /v1/setup/guide",
    "POST /v1/setup/check",
    "GET /v1/agent/context",
    "POST /v1/sync/now",
    "GET /v1/events",
    "GET /v1/ws",
    "GET /v1/events/recent",
    "GET /v1/devices",
    "POST /v1/notifications/check",
    "POST /v1/notifications/enable",
    "POST /v1/notifications/disable",
    "GET /v1/contacts",
    "GET /v1/contacts/search",
    "GET /v1/notifications",
    "GET /v1/notifications/apps",
    "PUT /v1/notifications/apps/{appIdentifier}/rule",
    "GET /v1/notifications/history",
    "DELETE /v1/notifications/history",
    "POST /v1/notifications/{notificationUid}/dismiss",
    "POST /v1/notifications/{notificationUid}/actions/{action}",
    "GET /v1/messages/folders",
    "GET /v1/messages",
    "GET /v1/cache/messages",
    "GET /v1/conversations",
    "GET /v1/conversations/{conversationId}",
    "POST /v1/messages/resolve",
    "POST /v1/messages/send"
};

if (daemonOptions.EnableExperimentalPairingApi)
{
    publicEndpoints.Add("GET /v1/pairing/candidates");
    publicEndpoints.Add("POST /v1/pairing/pair");
    publicEndpoints.Add("POST /v1/pairing/unpair");
}

// When the UI is deployed, / serves the SPA via the fallback.
// Otherwise, serve the JSON discovery document at /.
if (!hasUi)
{
    app.MapGet(
        "/",
        (RuntimeStateService runtimeStateService) =>
        {
            var runtime = runtimeStateService.GetSnapshot();
            return Results.Ok(
                new
                {
                    name = "adit",
                    daemon = "Adit.Daemon",
                    apiVersion = "v1",
                    listen = daemonOptions.ListenUrl,
                    packageIdentity = PackageIdentitySnapshot.Capture(),
                    runtime,
                    setup = CapabilitySnapshotBuilder.BuildSetup(runtime, daemonOptions),
                    security = BuildSecurityDescriptor(daemonOptions, hasUi),
                    webSocketUrl = BuildWebSocketUrl(daemonOptions.ListenUrl),
                    setupGuide = "/v1/setup/guide",
                    endpoints = publicEndpoints
                });
        });
}

// Always available at /v1/info regardless of UI deployment.
app.MapGet(
    "/v1/info",
    (RuntimeStateService runtimeStateService) =>
    {
        var runtime = runtimeStateService.GetSnapshot();
        return Results.Ok(
            new
            {
                name = "adit",
                daemon = "Adit.Daemon",
                apiVersion = "v1",
                listen = daemonOptions.ListenUrl,
                packageIdentity = PackageIdentitySnapshot.Capture(),
                runtime,
                setup = CapabilitySnapshotBuilder.BuildSetup(runtime, daemonOptions),
                security = BuildSecurityDescriptor(daemonOptions, hasUi),
                webSocketUrl = BuildWebSocketUrl(daemonOptions.ListenUrl),
                setupGuide = "/v1/setup/guide",
                endpoints = publicEndpoints
            });
    });

SetupGuideSnapshot BuildSetupGuide(RuntimeStateService runtimeStateService)
{
    var runtime = runtimeStateService.GetSnapshot();
    return CapabilitySnapshotBuilder.BuildGuide(runtime, daemonOptions);
}

app.MapGet("/v1/setup/guide", BuildSetupGuide);
app.MapPost("/v1/setup/check", BuildSetupGuide);

app.MapGet(
    "/v1/agent/context",
    (RuntimeStateService runtimeStateService) =>
    {
        var runtime = runtimeStateService.GetSnapshot();
        var setup = CapabilitySnapshotBuilder.BuildSetup(runtime, daemonOptions);
        var capabilities = CapabilitySnapshotBuilder.Build(runtime, daemonOptions);
        var doctor = CapabilitySnapshotBuilder.BuildDoctor(runtime, daemonOptions);
        var setupGuide = CapabilitySnapshotBuilder.BuildGuide(runtime, daemonOptions);
        return Results.Ok(
            new
            {
                name = "adit",
                daemon = "Adit.Daemon",
                apiVersion = "v1",
                listen = daemonOptions.ListenUrl,
                webSocketUrl = BuildWebSocketUrl(daemonOptions.ListenUrl),
                runtime,
                setup,
                security = BuildSecurityDescriptor(daemonOptions, hasUi),
                capabilities,
                doctor,
                setupGuide,
                agent = new
                {
                    preferredReadOrder = new[]
                    {
                        "GET /v1/setup/guide",
                        "GET /v1/agent/context",
                        "GET /v1/conversations",
                        "GET /v1/conversations/{conversationId}"
                    },
                    sendWorkflow = new[]
                    {
                        "Read setupGuide before making setup or recovery suggestions.",
                        "Use conversationId for replies to known one-to-one threads when possible.",
                        "Call POST /v1/messages/resolve before sending if a model needs a no-side-effect target/recipient check.",
                        "Fall back to contactId/contactName or an explicit recipient when conversationId is unavailable."
                    },
                    sendCapabilities = new
                    {
                        supportsConversationId = true,
                        supportsDryRunResolution = true,
                        recipientPriority = new[]
                        {
                            "recipient",
                            "conversationId",
                            "contactId/contactName"
                        }
                    },
                    integrationHints = new
                    {
                        recommendedHost = "claude_code_project",
                        suggestedPrompt = "Set this up for Claude Code in this repo.",
                        projectFiles = new[]
                        {
                            ".mcp.json",
                            ".claude/agents/adit-operator.md"
                        }
                    }
                },
                endpoints = publicEndpoints
            });
    });

app.MapGet(
    "/v1/status",
    async (DeviceCatalog deviceCatalog, PhoneLinkProcessCatalog processCatalog, RuntimeStateService runtimeStateService) =>
    {
        var runtime = runtimeStateService.GetSnapshot();
        var leDevices = await deviceCatalog.ListPairedBluetoothLeDevicesAsync();
        var endpoints = await deviceCatalog.ListPairedBluetoothEndpointsAsync();
        return Results.Ok(
            new
            {
                packageIdentity = PackageIdentitySnapshot.Capture(),
                runtime,
                setup = CapabilitySnapshotBuilder.BuildSetup(runtime, daemonOptions),
                capabilities = CapabilitySnapshotBuilder.Build(runtime, daemonOptions),
                notificationsSetup = CapabilitySnapshotBuilder.BuildNotificationsBootstrap(runtime, daemonOptions),
                notificationsBootstrap = CapabilitySnapshotBuilder.BuildNotificationsBootstrap(runtime, daemonOptions),
                leDeviceCount = leDevices.Count,
                endpointCount = endpoints.Count,
                processes = processCatalog.ListRunning(),
                leDevices,
                endpoints
            });
    });

app.MapGet(
    "/v1/runtime",
    (RuntimeStateService runtimeStateService) => Results.Ok(runtimeStateService.GetSnapshot()));

app.MapGet(
    "/v1/capabilities",
    (RuntimeStateService runtimeStateService) =>
    {
        var runtime = runtimeStateService.GetSnapshot();
        return Results.Ok(
            new
            {
                runtime,
                setup = CapabilitySnapshotBuilder.BuildSetup(runtime, daemonOptions),
                capabilities = CapabilitySnapshotBuilder.Build(runtime, daemonOptions),
                notificationsSetup = CapabilitySnapshotBuilder.BuildNotificationsBootstrap(runtime, daemonOptions),
                notificationsBootstrap = CapabilitySnapshotBuilder.BuildNotificationsBootstrap(runtime, daemonOptions)
            });
    });

app.MapGet(
    "/v1/doctor",
    (RuntimeStateService runtimeStateService) =>
    {
        var runtime = runtimeStateService.GetSnapshot();
        return Results.Ok(
            new
            {
                runtime,
                setup = CapabilitySnapshotBuilder.BuildSetup(runtime, daemonOptions),
                doctor = CapabilitySnapshotBuilder.BuildDoctor(runtime, daemonOptions),
                // A malformed config file is swallowed at load and the daemon boots on defaults,
                // so this is the only way to tell "no file" from "file present but not applying".
                configFile = daemonOptions.ConfigFilePath,
                notificationDelivery = new
                {
                    toasts = daemonOptions.EnableWindowsToasts,
                    reverseClear = daemonOptions.EnableReverseClear,
                    history = daemonOptions.EnableNotificationHistory,
                    historyRetentionDays = daemonOptions.NotificationHistoryRetentionDays
                }
            });
    });

IResult BuildNotificationsCheck(RuntimeStateService runtimeStateService)
{
    var runtime = runtimeStateService.GetSnapshot();
    var notificationsSetup = CapabilitySnapshotBuilder.BuildNotificationsBootstrap(runtime, daemonOptions);
    return Results.Ok(
        new
        {
            runtime,
            capability = CapabilitySnapshotBuilder.Build(runtime, daemonOptions).Notifications,
            notificationsSetup,
            notificationsBootstrap = notificationsSetup
        });
}

async Task<IResult> EnableNotificationsAsync(
    DeviceSyncService syncService,
    CancellationToken cancellationToken)
{
    var result = await syncService.SetNotificationsEnabledAsync(true, cancellationToken);
    return result.Ready
        ? Results.Ok(result)
        : Results.Json(result, statusCode: StatusCodes.Status409Conflict);
}

async Task<IResult> DisableNotificationsAsync(
    DeviceSyncService syncService,
    CancellationToken cancellationToken)
{
    var result = await syncService.SetNotificationsEnabledAsync(false, cancellationToken);
    return Results.Ok(result);
}

app.MapPost("/v1/notifications/check", BuildNotificationsCheck);
app.MapPost("/v1/notifications/enable", EnableNotificationsAsync);
app.MapPost("/v1/notifications/disable", DisableNotificationsAsync);

// Compatibility aliases for older bootstrap naming.
app.MapPost("/v1/bootstrap/notifications/check", BuildNotificationsCheck);
app.MapPost("/v1/bootstrap/notifications/enable", EnableNotificationsAsync);
app.MapPost("/v1/bootstrap/notifications/disable", DisableNotificationsAsync);

app.MapPost(
    "/v1/sync/now",
    (string? reason, DeviceSyncService syncService) =>
    {
        syncService.RequestSync(string.IsNullOrWhiteSpace(reason) ? "manual" : reason.Trim());
        return Results.Accepted(
            value: new
            {
                accepted = true,
                reason = string.IsNullOrWhiteSpace(reason) ? "manual" : reason.Trim()
            });
    });

app.MapGet(
    "/v1/events/recent",
    (int? limit, DaemonEventHub eventHub) => Results.Ok(
        new
        {
            count = Math.Max(1, limit ?? 25),
            events = eventHub.GetRecent(limit ?? 25)
        }));

app.MapGet(
    "/v1/thread-chooser/status",
    async Task<IResult> (
        LearnedThreadReranker learnedThreadReranker,
        CancellationToken cancellationToken) =>
    {
        var status = await learnedThreadReranker.GetStatusAsync(cancellationToken);
        return Results.Ok(status);
    });

app.MapGet(
    "/v1/events",
    async (
        HttpContext context,
        DaemonEventHub eventHub,
        RuntimeStateService runtimeStateService,
        CancellationToken cancellationToken) =>
    {
        context.Response.Headers.CacheControl = "no-cache";
        context.Response.Headers.Connection = "keep-alive";
        context.Response.ContentType = "text/event-stream";

        await WriteSseAsync(
            context,
            new DaemonEventRecord(
                0,
                DateTimeOffset.UtcNow,
                "hello",
                new
                {
                    runtime = runtimeStateService.GetSnapshot()
                }),
            cancellationToken);

        await using var subscription = eventHub.Subscribe(cancellationToken);
        await foreach (var item in subscription.Reader.ReadAllAsync(cancellationToken))
        {
            await WriteSseAsync(context, item, cancellationToken);
        }
    });

app.MapGet(
    "/v1/ws",
    async (
        HttpContext context,
        DaemonEventHub eventHub,
        RuntimeStateService runtimeStateService,
        CancellationToken cancellationToken) =>
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsJsonAsync(
                new
                {
                    error = "WebSocket upgrade required."
                },
                cancellationToken);
            return;
        }

        using var socket = await context.WebSockets.AcceptWebSocketAsync();

        // The send loop below only wakes when an event is published, so on its own it never
        // observes a client close frame: a closed tab would hold its connection and its hub
        // subscription until the next event happened to come along. Drain the receive side
        // concurrently so a disconnect cancels the loop immediately.
        using var connectionClosed = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var receiveLoop = DrainWebSocketAsync(socket, connectionClosed);

        try
        {
            await WriteWebSocketAsync(
                socket,
                new DaemonEventRecord(
                    0,
                    DateTimeOffset.UtcNow,
                    "hello",
                    new
                    {
                        runtime = runtimeStateService.GetSnapshot()
                    }),
                connectionClosed.Token);

            await using var subscription = eventHub.Subscribe(connectionClosed.Token);
            await foreach (var item in subscription.Reader.ReadAllAsync(connectionClosed.Token))
            {
                if (socket.State != WebSocketState.Open)
                {
                    break;
                }

                await WriteWebSocketAsync(socket, item, connectionClosed.Token);
            }
        }
        catch (OperationCanceledException)
        {
            // Client disconnected or the host is shutting down.
        }
        catch (WebSocketException)
        {
            // Peer vanished mid-write.
        }
        finally
        {
            await connectionClosed.CancelAsync();
            await receiveLoop;
        }

        if (socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
        {
            try
            {
                using var closeTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "bye", closeTimeout.Token);
            }
            catch (OperationCanceledException)
            {
            }
            catch (WebSocketException)
            {
            }
        }
    });

app.MapGet(
    "/v1/devices",
    async (DeviceCatalog deviceCatalog) =>
    {
        var leDevices = await deviceCatalog.ListPairedBluetoothLeDevicesAsync();
        var endpoints = await deviceCatalog.ListPairedBluetoothEndpointsAsync();
        return Results.Ok(new { leDevices, endpoints });
    });

if (daemonOptions.EnableExperimentalPairingApi)
{
    app.MapGet(
        "/v1/pairing/candidates",
        async Task<IResult> (
            bool? paired,
            string? transport,
            string? nameContains,
            BluetoothPairingService pairingService,
            CancellationToken cancellationToken) =>
        {
            var effectivePaired = paired ?? false;
            var candidates = await pairingService.ListCandidatesAsync(
                effectivePaired,
                transport,
                nameContains,
                cancellationToken);
            return Results.Ok(
                new
                {
                    paired = effectivePaired,
                    transport = BluetoothPairingConventions.NormalizeTransport(transport),
                    count = candidates.Count,
                    candidates
                });
        });

    app.MapPost(
        "/v1/pairing/pair",
        async Task<IResult> (
            PairDeviceRequest request,
            BluetoothPairingService pairingService,
            DeviceSyncService syncService,
            DaemonEventHub eventHub,
            CancellationToken cancellationToken) =>
        {
            var candidate = await ResolvePairingCandidateAsync(
                pairingService,
                request.DeviceId,
                request.NameContains,
                paired: false,
                request.Transport,
                cancellationToken);
            if (candidate is null)
            {
                return Results.NotFound(new { error = "No unpaired Bluetooth candidate matched the request." });
            }

            var protectionLevel = ParseProtectionLevel(request.ProtectionLevel);
            if (protectionLevel is null)
            {
                return Results.BadRequest(
                    new
                    {
                        error = "protectionLevel must be one of: default, none, encryption, encryption_and_authentication."
                    });
            }

            var result = await pairingService.PairAsync(candidate.Id, request.Pin, protectionLevel.Value, cancellationToken);
            eventHub.Publish(
                "pairing.completed",
                new
                {
                    candidate,
                    result
                });

            if (request.AutoSyncAfterPair && result.IsPaired)
            {
                syncService.RequestSync("pairing_completed");
            }

            return result.IsPaired
                ? Results.Ok(new { candidate, result })
                : Results.StatusCode(StatusCodes.Status409Conflict);
        });

    app.MapPost(
        "/v1/pairing/unpair",
        async Task<IResult> (
            UnpairDeviceRequest request,
            BluetoothPairingService pairingService,
            DeviceSyncService syncService,
            DaemonEventHub eventHub,
            CancellationToken cancellationToken) =>
        {
            var candidate = await ResolvePairingCandidateAsync(
                pairingService,
                request.DeviceId,
                request.NameContains,
                paired: true,
                request.Transport,
                cancellationToken);
            if (candidate is null)
            {
                return Results.NotFound(new { error = "No paired Bluetooth candidate matched the request." });
            }

            var result = await pairingService.UnpairAsync(candidate.Id, cancellationToken);
            eventHub.Publish(
                "pairing.unpaired",
                new
                {
                    candidate,
                    result
                });

            if (request.AutoSyncAfterUnpair)
            {
                syncService.RequestSync("pairing_unpaired");
            }

            return Results.Ok(new { candidate, result });
        });
}

app.MapGet(
    "/v1/contacts",
    async Task<IResult> (
        string? deviceId,
        string? nameContains,
        bool? evictPhoneLink,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        PhoneLinkEvictionPolicy evictionPolicy,
        PbapContactsService contactsService,
        CancellationToken cancellationToken) =>
    {
        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No classic Bluetooth target matched the requested device." });
        }

        var contacts = await contactsService.PullContactsAsync(
            target,
            await evictionPolicy.ShouldEvictForContactsAsync(
                target,
                evictPhoneLink,
                cancellationToken),
            cancellationToken);
        return Results.Ok(new { target, count = contacts.Count, contacts });
    });

app.MapGet(
    "/v1/contacts/search",
    async Task<IResult> (
        string query,
        string? deviceId,
        string? nameContains,
        int? limit,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        SqliteCacheStore cacheStore,
        CancellationToken cancellationToken) =>
    {
        if (string.IsNullOrWhiteSpace(query))
        {
            return Results.BadRequest(new { error = "query is required." });
        }

        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No cached or paired target matched the requested device." });
        }

        var contacts = await cacheStore.SearchContactsAsync(target.Id, query, limit is > 0 ? Math.Min(limit.Value, 500) : 20, cancellationToken);
        return Results.Ok(new { target, count = contacts.Count, contacts });
    });

app.MapGet(
    "/v1/notifications",
    async Task<IResult> (
        string? deviceId,
        string? nameContains,
        bool? activeOnly,
        string? appIdentifier,
        int? limit,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        SqliteCacheStore cacheStore,
        CancellationToken cancellationToken) =>
    {
        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No cached target matched the requested device." });
        }

        var notifications = await cacheStore.GetNotificationsAsync(
            target.Id,
            activeOnly ?? true,
            appIdentifier,
            limit is > 0 ? Math.Min(limit.Value, 500) : 50,
            cancellationToken);
        return Results.Ok(new { target, count = notifications.Count, notifications });
    });

app.MapGet(
    "/v1/notifications/apps",
    async (SqliteCacheStore cacheStore, CancellationToken cancellationToken) =>
    {
        var apps = await cacheStore.GetNotificationAppsAsync(cancellationToken);
        return Results.Ok(new { count = apps.Count, apps });
    });

app.MapPut(
    "/v1/notifications/apps/{appIdentifier}/rule",
    async Task<IResult> (
        string appIdentifier,
        NotificationRuleRequest request,
        SqliteCacheStore cacheStore,
        DaemonEventHub eventHub,
        CancellationToken cancellationToken) =>
    {
        if (!TryParseRuleLevel(request.Level, out var level))
        {
            return Results.BadRequest(new { error = "level must be one of: allow, quiet, block." });
        }

        if (!await cacheStore.SetNotificationRuleAsync(appIdentifier, level, cancellationToken))
        {
            // ANCS only reveals a bundle identifier once that app has notified, so an unknown
            // identifier is far more likely to be a typo than a real app to pre-configure.
            return Results.NotFound(
                new
                {
                    error = "Unknown app identifier. An app must send at least one notification "
                        + "before a rule can be set for it.",
                    apps = "/v1/notifications/apps"
                });
        }

        eventHub.Publish(
            "notifications.rule_changed",
            new
            {
                appIdentifier,
                level = level.ToString().ToLowerInvariant()
            });

        return Results.Ok(new { appIdentifier, level = level.ToString().ToLowerInvariant() });
    });

app.MapGet(
    "/v1/notifications/history",
    async Task<IResult> (
        string? appIdentifier,
        int? limit,
        NotificationHistoryStore historyStore,
        CancellationToken cancellationToken) =>
    {
        if (!historyStore.IsEnabled)
        {
            return Results.Ok(
                new
                {
                    enabled = false,
                    count = 0,
                    history = Array.Empty<object>(),
                    hint = "Set ADIT_ENABLE_NOTIFICATION_HISTORY=true to record notification history."
                });
        }

        var history = await historyStore.GetAsync(
            appIdentifier,
            limit is > 0 ? Math.Min(limit.Value, 500) : 100,
            cancellationToken);

        return Results.Ok(
            new
            {
                enabled = true,
                retentionDays = (int)historyStore.Retention.TotalDays,
                count = history.Count,
                history
            });
    });

app.MapDelete(
    "/v1/notifications/history",
    async (NotificationHistoryStore historyStore, CancellationToken cancellationToken) =>
    {
        var removed = await historyStore.ClearAsync(cancellationToken);
        return Results.Ok(new { removed });
    });

app.MapPost(
    "/v1/notifications/{notificationUid:long}/dismiss",
    async Task<IResult> (
        long notificationUid,
        AncsSession ancsSession,
        CancellationToken cancellationToken) =>
    {
        if (notificationUid <= 0 || notificationUid > uint.MaxValue)
        {
            return Results.BadRequest(new { error = "notificationUid must be a positive 32-bit integer." });
        }

        // ANCS has no distinct "clear" verb: the negative action is what iOS's own
        // swipe-to-dismiss performs, so it is what clearing maps onto.
        var cleared = await ancsSession.PerformActionAsync(
            (uint)notificationUid,
            NotificationAction.Negative,
            cancellationToken);

        return cleared
            ? Results.Ok(new { notificationUid, dismissed = true })
            : Results.StatusCode(StatusCodes.Status409Conflict);
    });

app.MapPost(
    "/v1/notifications/{notificationUid:long}/actions/{action}",
    async Task<IResult> (
        long notificationUid,
        string action,
        AncsSession ancsSession,
        CancellationToken cancellationToken) =>
    {
        if (notificationUid <= 0 || notificationUid > uint.MaxValue)
        {
            return Results.BadRequest(new { error = "notificationUid must be a positive 32-bit integer." });
        }

        var parsedAction = action.Trim().ToLowerInvariant() switch
        {
            "positive" => NotificationAction.Positive,
            "negative" => NotificationAction.Negative,
            _ => (NotificationAction?)null
        };

        if (parsedAction is null)
        {
            return Results.BadRequest(new { error = "action must be positive or negative." });
        }

        var accepted = await ancsSession.PerformActionAsync((uint)notificationUid, parsedAction.Value, cancellationToken);
        return accepted
            ? Results.Ok(
                new
                {
                    notificationUid,
                    action = parsedAction.Value.ToString().ToLowerInvariant(),
                    accepted = true
                })
            : Results.StatusCode(StatusCodes.Status409Conflict);
    });

app.MapGet(
    "/v1/messages/folders",
    async Task<IResult> (
        string? deviceId,
        string? nameContains,
        bool? evictPhoneLink,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        PhoneLinkEvictionPolicy evictionPolicy,
        MapRealtimeSession mapRealtimeSession,
        MapMessagingService messagingService,
        CancellationToken cancellationToken) =>
    {
        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No classic Bluetooth target matched the requested device." });
        }

        var resolvedEvictPhoneLink = await evictionPolicy.ShouldEvictForMapAsync(
            target,
            evictPhoneLink,
            cancellationToken);
        var folders = await ListFoldersViaBestAvailableAsync(
            target,
            resolvedEvictPhoneLink,
            mapRealtimeSession,
            messagingService,
            cancellationToken);
        return Results.Ok(new { target, count = folders.Count, folders });
    });

app.MapGet(
    "/v1/messages",
    async Task<IResult> (
        string? deviceId,
        string? nameContains,
        string? folder,
        int? limit,
        bool? evictPhoneLink,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        PhoneLinkEvictionPolicy evictionPolicy,
        MapRealtimeSession mapRealtimeSession,
        MapMessagingService messagingService,
        CancellationToken cancellationToken) =>
    {
        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No classic Bluetooth target matched the requested device." });
        }

        var resolvedFolder = string.IsNullOrWhiteSpace(folder) ? "inbox" : folder.Trim();
        var resolvedLimit = limit is > 0 ? limit.Value : 25;
        var resolvedEvictPhoneLink = await evictionPolicy.ShouldEvictForMapAsync(
            target,
            evictPhoneLink,
            cancellationToken);
        var listing = await ListMessagesViaBestAvailableAsync(
            target,
            resolvedFolder,
            resolvedLimit,
            resolvedEvictPhoneLink,
            mapRealtimeSession,
            messagingService,
            cancellationToken);
        return Results.Ok(new { target, listing });
    });

app.MapGet(
    "/v1/cache/messages",
    async Task<IResult> (
        string? deviceId,
        string? nameContains,
        string? folder,
        string? conversationId,
        int? limit,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        SqliteCacheStore cacheStore,
        CancellationToken cancellationToken) =>
    {
        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No cached target matched the requested device." });
        }

        var resolvedConversationId = !string.IsNullOrWhiteSpace(conversationId)
            ? await cacheStore.ResolveConversationIdAsync(target.Id, conversationId, cancellationToken) ?? conversationId
            : null;
        var messages = await cacheStore.GetStoredMessagesAsync(
            target.Id,
            folder,
            resolvedConversationId,
            limit is > 0 ? Math.Min(limit.Value, 500) : 50,
            cancellationToken);
        return Results.Ok(new { target, conversationId = resolvedConversationId, count = messages.Count, messages });
    });

app.MapGet(
    "/v1/conversations",
    async Task<IResult> (
        string? deviceId,
        string? nameContains,
        int? limit,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        SqliteCacheStore cacheStore,
        CancellationToken cancellationToken) =>
    {
        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No cached target matched the requested device." });
        }

        var conversations = await cacheStore.GetConversationsAsync(target.Id, limit is > 0 ? Math.Min(limit.Value, 500) : 50, cancellationToken);
        return Results.Ok(new { target, count = conversations.Count, conversations });
    });

app.MapGet(
    "/v1/conversations/{conversationId}",
    async Task<IResult> (
        string conversationId,
        string? deviceId,
        string? nameContains,
        int? limit,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        SqliteCacheStore cacheStore,
        CancellationToken cancellationToken) =>
    {
        var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
        if (target is null)
        {
            return Results.NotFound(new { error = "No cached target matched the requested device." });
        }

        var resolvedConversationId = await cacheStore.ResolveConversationIdAsync(target.Id, conversationId, cancellationToken)
            ?? conversationId;
        var messages = await cacheStore.GetStoredMessagesAsync(
            target.Id,
            null,
            resolvedConversationId,
            limit is > 0 ? limit.Value : 100,
            cancellationToken);
        return Results.Ok(new { target, conversationId = resolvedConversationId, count = messages.Count, messages });
    });

app.MapPost(
    "/v1/messages/resolve",
    async Task<IResult> (
        ResolveMessageRequest request,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        SqliteCacheStore cacheStore,
        CancellationToken cancellationToken) =>
    {
        var (plan, error, statusCode) = await ResolveMessagePlanAsync(
            deviceCatalog,
            runtimeStateService,
            cacheStore,
            daemonOptions,
            request.DeviceId,
            request.NameContains,
            request.Recipient,
            request.ContactId,
            request.ContactName,
            request.PreferredNumber,
            request.ConversationId,
            cancellationToken);
        if (plan is null)
        {
            return Results.Json(new { error }, statusCode: statusCode);
        }

        var body = string.IsNullOrWhiteSpace(request.Body) ? null : request.Body;
        return Results.Ok(
            new
            {
                ready = !string.IsNullOrWhiteSpace(body),
                target = plan.Target,
                recipient = plan.Recipient,
                resolutionSource = plan.ResolutionSource,
                resolvedContact = plan.ResolvedContact?.Contact,
                resolvedConversation = plan.ResolvedConversation?.Conversation,
                resolvedParticipant = plan.ResolvedConversation?.Participant,
                bodyRequired = string.IsNullOrWhiteSpace(body),
                recommendedNextAction = string.IsNullOrWhiteSpace(body)
                    ? "Provide a body, then POST /v1/messages/send with the returned sendRequest."
                    : "POST /v1/messages/send with the returned sendRequest.",
                sendRequest = new
                {
                    recipient = plan.Recipient,
                    body = body ?? string.Empty,
                    deviceId = plan.Target.Id,
                    contactId = plan.ResolvedContact?.Contact.UniqueIdentifier,
                    contactName = plan.ResolvedContact?.Contact.DisplayName,
                    preferredNumber = request.PreferredNumber,
                    conversationId = plan.ResolvedConversation?.Conversation.ConversationId ?? request.ConversationId,
                    autoSyncAfterSend = true,
                    evictPhoneLink = request.EvictPhoneLink
                }
            });
    });

app.MapPost(
    "/v1/messages/send",
    async Task<IResult> (
        SendMessageRequest request,
        DeviceCatalog deviceCatalog,
        RuntimeStateService runtimeStateService,
        SqliteCacheStore cacheStore,
        DeviceFusionCoordinator fusionCoordinator,
        PhoneLinkEvictionPolicy evictionPolicy,
        MapRealtimeSession mapRealtimeSession,
        MapMessagingService messagingService,
        DeviceSyncService syncService,
        DaemonEventHub eventHub,
        CancellationToken cancellationToken) =>
    {
        if (string.IsNullOrWhiteSpace(request.Body))
        {
            return Results.BadRequest(new { error = "body is required." });
        }

        var (plan, error, statusCode) = await ResolveMessagePlanAsync(
            deviceCatalog,
            runtimeStateService,
            cacheStore,
            daemonOptions,
            request.DeviceId,
            request.NameContains,
            request.Recipient,
            request.ContactId,
            request.ContactName,
            request.PreferredNumber,
            request.ConversationId,
            cancellationToken);
        if (plan is null)
        {
            return Results.Json(new { error }, statusCode: statusCode);
        }

        var sendIntentId = await fusionCoordinator.RunAsync(
            plan.Target.Id,
            "send_intent_create",
            ct => cacheStore.CreateSendIntentAsync(
                plan.Target.Id,
                plan.Recipient,
                plan.ResolvedContact,
                request.Body,
                ct),
            cancellationToken);
        var result = await SendViaBestAvailableAsync(
            plan.Target,
            plan.Recipient,
            request.Body,
            request.EvictPhoneLink || await evictionPolicy.ShouldEvictForMapAsync(plan.Target, cancellationToken),
            mapRealtimeSession,
            messagingService,
            cancellationToken);
        await fusionCoordinator.RunAsync(
            plan.Target.Id,
            "send_intent_complete",
            ct => cacheStore.CompleteSendIntentAsync(plan.Target.Id, sendIntentId, result, ct),
            cancellationToken);

        eventHub.Publish(
            "message.sent",
            new
            {
                sendIntentId,
                target = plan.Target,
                recipient = plan.Recipient,
                resolutionSource = plan.ResolutionSource,
                resolvedContact = plan.ResolvedContact?.Contact.DisplayName,
                resolvedConversation = plan.ResolvedConversation?.Conversation.ConversationId,
                result
            });

        if (request.AutoSyncAfterSend)
        {
            syncService.RequestSync("post_send");
        }

        return Results.Ok(
            new
            {
                sendIntentId,
                target = plan.Target,
                recipient = plan.Recipient,
                resolutionSource = plan.ResolutionSource,
                resolvedContact = plan.ResolvedContact?.Contact,
                resolvedConversation = plan.ResolvedConversation?.Conversation,
                result
            });
    });

if (Directory.Exists(uiPath))
{
    app.MapFallback(async context =>
    {
        context.Response.ContentType = "text/html";
        await context.Response.SendFileAsync(Path.Combine(uiPath, "index.html"));
    });
}

app.Run();

static string BuildWebSocketUrl(string listenUrl)
{
    var url = new Uri(listenUrl);
    var builder = new UriBuilder(url)
    {
        Scheme = url.Scheme.Equals("https", StringComparison.OrdinalIgnoreCase) ? "wss" : "ws",
        Path = "/v1/ws",
        Query = string.Empty
    };
    return builder.Uri.ToString();
}

static object BuildSecurityDescriptor(DaemonOptions daemonOptions, bool hasUi)
{
    return new
    {
        bind = "loopback_only",
        bearerTokenEnabled = daemonOptions.HasAuthToken,
        bearerTokenHeader = daemonOptions.HasAuthToken ? "Authorization: Bearer <token>" : null,
        eventStreamTokenQuery = daemonOptions.HasAuthToken ? "access_token" : null,
        trustedBrowserOriginPolicy = "same_origin_required_for_ws_events_and_browser_writes",
        trustedBrowserAuthPolicy = daemonOptions.HasAuthToken
            ? "all_api_clients_require_a_bearer_token_when_enabled"
            : "not_required",
        builtInUiTokenAware = hasUi
    };
}

static bool RequiresDaemonAccessToken(HttpContext context, bool hasUi)
{
    if (StartsWithPathSegment(context.Request.Path, "/v1"))
    {
        return true;
    }

    return !hasUi && MatchesPath(context.Request.Path, "/");
}

static bool RequiresTrustedBrowserOrigin(HttpContext context)
{
    if (MatchesPath(context.Request.Path, "/v1/ws") || MatchesPath(context.Request.Path, "/v1/events"))
    {
        return true;
    }

    return HttpMethods.IsPost(context.Request.Method)
        || HttpMethods.IsPut(context.Request.Method)
        || HttpMethods.IsPatch(context.Request.Method)
        || HttpMethods.IsDelete(context.Request.Method);
}

static bool IsBrowserRequest(HttpContext context)
{
    return context.Request.Headers.ContainsKey("Origin")
        || context.Request.Headers.ContainsKey("Sec-Fetch-Site");
}

static bool IsTrustedBrowserRequest(HttpContext context, Uri listenUri)
{
    if (HasOriginHeader(context))
    {
        return IsTrustedRequestOrigin(context, listenUri);
    }

    if (!context.Request.Headers.TryGetValue("Sec-Fetch-Site", out var fetchSiteValues) || fetchSiteValues.Count != 1)
    {
        return false;
    }

    return string.Equals(fetchSiteValues[0], "same-origin", StringComparison.OrdinalIgnoreCase);
}

static bool HasOriginHeader(HttpContext context)
{
    return context.Request.Headers.TryGetValue("Origin", out var originValues) && originValues.Count > 0;
}

static bool IsTrustedRequestOrigin(HttpContext context, Uri listenUri)
{
    if (!TryGetRequestOrigin(context, out var origin))
    {
        return false;
    }

    var expectedScheme = listenUri.Scheme.Equals(Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase)
        ? Uri.UriSchemeHttps
        : Uri.UriSchemeHttp;
    if (!origin.Scheme.Equals(expectedScheme, StringComparison.OrdinalIgnoreCase))
    {
        return false;
    }

    return IsLoopbackHost(origin.Host) && origin.Port == ResolveTrustedRequestOriginPort(context, listenUri);
}

static bool TryGetRequestOrigin(HttpContext context, [NotNullWhen(true)] out Uri? origin)
{
    origin = null;
    return context.Request.Headers.TryGetValue("Origin", out var originValues)
        && originValues.Count == 1
        && Uri.TryCreate(originValues[0], UriKind.Absolute, out origin);
}

static int ResolveTrustedRequestOriginPort(HttpContext context, Uri listenUri)
{
    if (listenUri.Port != 0)
    {
        return listenUri.Port;
    }

    if (context.Connection.LocalPort > 0)
    {
        return context.Connection.LocalPort;
    }

    if (context.Request.Host.Port is int requestPort && requestPort > 0)
    {
        return requestPort;
    }

    return listenUri.Scheme.Equals(Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase)
        ? 443
        : 80;
}

static bool HasValidDaemonAccessToken(HttpContext context, string expectedToken)
{
    if (TryGetBearerToken(context, out var headerToken) && SecureEquals(headerToken, expectedToken))
    {
        return true;
    }

    if (AllowsQueryAccessToken(context.Request.Path)
        && context.Request.Query.TryGetValue("access_token", out var queryTokens)
        && queryTokens.Count == 1
        && !string.IsNullOrEmpty(queryTokens[0])
        && SecureEquals(queryTokens[0]!, expectedToken))
    {
        return true;
    }

    return false;
}

static bool TryGetBearerToken(HttpContext context, [NotNullWhen(true)] out string? token)
{
    token = string.Empty;
    if (!context.Request.Headers.TryGetValue("Authorization", out var authValues) || authValues.Count != 1)
    {
        return false;
    }

    const string prefix = "Bearer ";
    var header = authValues[0];
    if (string.IsNullOrEmpty(header) || !header.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
    {
        return false;
    }

    token = header[prefix.Length..].Trim();
    return token.Length > 0;
}

static bool SecureEquals(string left, string right)
{
    var leftBytes = Encoding.UTF8.GetBytes(left);
    var rightBytes = Encoding.UTF8.GetBytes(right);
    return leftBytes.Length == rightBytes.Length && CryptographicOperations.FixedTimeEquals(leftBytes, rightBytes);
}

static bool AllowsQueryAccessToken(PathString path)
{
    return MatchesPath(path, "/v1/ws") || MatchesPath(path, "/v1/events");
}

static bool MatchesPath(PathString actualPath, string expectedPath)
{
    return string.Equals(actualPath.Value, expectedPath, StringComparison.OrdinalIgnoreCase);
}

static bool StartsWithPathSegment(PathString actualPath, string expectedSegment)
{
    var value = actualPath.Value ?? string.Empty;
    return value.Equals(expectedSegment, StringComparison.OrdinalIgnoreCase)
        || value.StartsWith($"{expectedSegment}/", StringComparison.OrdinalIgnoreCase);
}

static async Task WriteErrorResponseAsync(HttpContext context, int statusCode, string error)
{
    if (context.Response.HasStarted)
    {
        return;
    }

    context.Response.StatusCode = statusCode;
    await context.Response.WriteAsJsonAsync(new { error });
}

static void ConfigureLoopbackBinding(KestrelServerOptions options, Uri listenUri)
{
    if (listenUri.Port == 0)
    {
        options.Listen(
            ResolveLoopbackAddress(listenUri.Host),
            port: 0,
            listenOptions =>
            {
                if (listenUri.Scheme.Equals(Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase))
                {
                    listenOptions.UseHttps();
                }
            });
        return;
    }

    options.ListenLocalhost(
        listenUri.Port,
        listenOptions =>
        {
            if (listenUri.Scheme.Equals(Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase))
            {
                listenOptions.UseHttps();
            }
        });
}

static IPAddress ResolveLoopbackAddress(string host)
{
    return IPAddress.TryParse(host, out var address) && address.AddressFamily == System.Net.Sockets.AddressFamily.InterNetworkV6
        ? IPAddress.IPv6Loopback
        : IPAddress.Loopback;
}

static bool IsLoopbackHost(string host)
{
    return string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase)
        || (IPAddress.TryParse(host, out var address) && IPAddress.IsLoopback(address));
}

static string NormalizeHostedPath(string path)
{
    if (OperatingSystem.IsWindows() && path.StartsWith(@"\\?\", StringComparison.Ordinal))
    {
        return path[4..];
    }

    return path;
}

static async Task<BluetoothEndpointRecord?> ResolveClassicTargetAsync(
    DeviceCatalog deviceCatalog,
    RuntimeStateService runtimeStateService,
    DaemonOptions daemonOptions,
    string? deviceId,
    string? nameContains)
{
    if (!string.IsNullOrWhiteSpace(deviceId) || !string.IsNullOrWhiteSpace(nameContains))
    {
        // Caller-supplied filter: no sole-device fallback. Resolving a named device to a
        // different one would, on /v1/messages/send, send the message from the wrong phone.
        return await deviceCatalog.SelectClassicTargetAsync(deviceId, nameContains);
    }

    var runtimeTarget = runtimeStateService.GetSnapshot().Target;
    if (runtimeTarget is not null)
    {
        return runtimeTarget;
    }

    return await deviceCatalog.SelectClassicTargetAsync(
        null,
        daemonOptions.DefaultNameContains,
        allowSoleDeviceFallback: true);
}

static async Task<(ResolvedMessagePlan? Plan, string? Error, int StatusCode)> ResolveMessagePlanAsync(
    DeviceCatalog deviceCatalog,
    RuntimeStateService runtimeStateService,
    SqliteCacheStore cacheStore,
    DaemonOptions daemonOptions,
    string? deviceId,
    string? nameContains,
    string? recipient,
    string? contactId,
    string? contactName,
    string? preferredNumber,
    string? conversationId,
    CancellationToken cancellationToken)
{
    var target = await ResolveClassicTargetAsync(deviceCatalog, runtimeStateService, daemonOptions, deviceId, nameContains);
    if (target is null)
    {
        return (null, "No classic Bluetooth target matched the requested device.", StatusCodes.Status404NotFound);
    }

    if (!string.IsNullOrWhiteSpace(recipient))
    {
        return (
            new ResolvedMessagePlan(target, recipient.Trim(), "recipient", null, null),
            null,
            StatusCodes.Status200OK);
    }

    if (!string.IsNullOrWhiteSpace(conversationId))
    {
        var resolvedConversation = await cacheStore.ResolveConversationRecipientAsync(
            target.Id,
            conversationId,
            cancellationToken);
        if (resolvedConversation is null)
        {
            return (
                null,
                "conversationId did not resolve to a cached one-to-one thread with a phone recipient.",
                StatusCodes.Status400BadRequest);
        }

        return (
            new ResolvedMessagePlan(
                target,
                resolvedConversation.Recipient,
                "conversation",
                null,
                resolvedConversation),
            null,
            StatusCodes.Status200OK);
    }

    var resolvedContact = await cacheStore.ResolveRecipientAsync(
        target.Id,
        contactId,
        contactName,
        preferredNumber,
        cancellationToken);
    if (resolvedContact is null)
    {
        return (
            null,
            "recipient, conversationId, or a resolvable contact is required.",
            StatusCodes.Status400BadRequest);
    }

    return (
        new ResolvedMessagePlan(target, resolvedContact.Recipient, "contact", resolvedContact, null),
        null,
        StatusCodes.Status200OK);
}

static async Task<IReadOnlyList<string>> ListFoldersViaBestAvailableAsync(
    BluetoothEndpointRecord target,
    bool evictPhoneLink,
    MapRealtimeSession mapRealtimeSession,
    MapMessagingService messagingService,
    CancellationToken cancellationToken)
{
    if (CanUseLiveMap(target, mapRealtimeSession))
    {
        try
        {
            return await mapRealtimeSession.ListFoldersAsync(cancellationToken);
        }
        catch
        {
        }
    }

    return await messagingService.ListFoldersAsync(target, evictPhoneLink, cancellationToken);
}

static async Task<MessageFolderListing> ListMessagesViaBestAvailableAsync(
    BluetoothEndpointRecord target,
    string folder,
    int limit,
    bool evictPhoneLink,
    MapRealtimeSession mapRealtimeSession,
    MapMessagingService messagingService,
    CancellationToken cancellationToken)
{
    if (CanUseLiveMap(target, mapRealtimeSession))
    {
        try
        {
            return await mapRealtimeSession.ListMessagesAsync(folder, limit, cancellationToken);
        }
        catch
        {
        }
    }

    return await messagingService.ListMessagesAsync(target, folder, limit, evictPhoneLink, cancellationToken);
}

static async Task<SendMessageResult> SendViaBestAvailableAsync(
    BluetoothEndpointRecord target,
    string recipient,
    string body,
    bool evictPhoneLink,
    MapRealtimeSession mapRealtimeSession,
    MapMessagingService messagingService,
    CancellationToken cancellationToken)
{
    if (CanUseLiveMap(target, mapRealtimeSession))
    {
        try
        {
            return await mapRealtimeSession.SendMessageAsync(recipient, body, cancellationToken);
        }
        catch
        {
        }
    }

    return await messagingService.SendMessageAsync(target, recipient, body, evictPhoneLink, cancellationToken);
}

static bool CanUseLiveMap(BluetoothEndpointRecord target, MapRealtimeSession mapRealtimeSession)
{
    return mapRealtimeSession.CurrentTarget is not null
        && mapRealtimeSession.CurrentPhase == DeviceSessionPhase.Connected
        && string.Equals(mapRealtimeSession.CurrentTarget.Id, target.Id, StringComparison.OrdinalIgnoreCase);
}

static async Task<BluetoothPairingCandidateRecord?> ResolvePairingCandidateAsync(
    BluetoothPairingService pairingService,
    string? deviceId,
    string? nameContains,
    bool paired,
    string? transport,
    CancellationToken cancellationToken)
{
    if (string.IsNullOrWhiteSpace(deviceId) && string.IsNullOrWhiteSpace(nameContains))
    {
        return null;
    }

    return await pairingService.ResolveCandidateAsync(
        deviceId,
        nameContains,
        paired,
        transport,
        cancellationToken);
}

static DevicePairingProtectionLevel? ParseProtectionLevel(string? protectionLevel)
{
    return protectionLevel?.Trim().ToLowerInvariant() switch
    {
        null or "" or "default" => DevicePairingProtectionLevel.Default,
        "none" => DevicePairingProtectionLevel.None,
        "encryption" => DevicePairingProtectionLevel.Encryption,
        "encryptionandauthentication" or "encryption_and_authentication" or "auth" =>
            DevicePairingProtectionLevel.EncryptionAndAuthentication,
        _ => null
    };
}

async Task WriteSseAsync(
    HttpContext context,
    DaemonEventRecord item,
    CancellationToken cancellationToken)
{
    var payload = JsonSerializer.Serialize(item, eventJsonOptions);
    await context.Response.WriteAsync($"id: {item.Sequence}\n", cancellationToken);
    await context.Response.WriteAsync($"event: {item.Type}\n", cancellationToken);
    await context.Response.WriteAsync($"data: {payload}\n\n", cancellationToken);
    await context.Response.Body.FlushAsync(cancellationToken);
}

bool TryParseRuleLevel(string? value, out NotificationRuleLevel level)
{
    switch (value?.Trim().ToLowerInvariant())
    {
        case "allow":
            level = NotificationRuleLevel.Allow;
            return true;
        case "quiet":
            level = NotificationRuleLevel.Quiet;
            return true;
        case "block":
            level = NotificationRuleLevel.Block;
            return true;
        default:
            level = NotificationRuleLevel.Allow;
            return false;
    }
}

async Task WriteWebSocketAsync(
    WebSocket socket,
    DaemonEventRecord item,
    CancellationToken cancellationToken)
{
    var payload = JsonSerializer.SerializeToUtf8Bytes(item, eventJsonOptions);
    await socket.SendAsync(payload, WebSocketMessageType.Text, true, cancellationToken);
}

// Clients are not expected to send anything, but the receive side still has to be pumped for
// the socket to notice a close frame. Signals `connectionClosed` once the peer goes away.
static async Task DrainWebSocketAsync(WebSocket socket, CancellationTokenSource connectionClosed)
{
    var buffer = new byte[512];
    try
    {
        while (socket.State == WebSocketState.Open)
        {
            var result = await socket.ReceiveAsync(buffer, connectionClosed.Token);
            if (result.MessageType == WebSocketMessageType.Close)
            {
                break;
            }
        }
    }
    catch (OperationCanceledException)
    {
    }
    catch (WebSocketException)
    {
    }
    finally
    {
        try
        {
            await connectionClosed.CancelAsync();
        }
        catch (ObjectDisposedException)
        {
        }
    }
}

public partial class Program
{
}
