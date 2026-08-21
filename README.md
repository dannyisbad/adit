# adit

A Windows-first iPhone bridge daemon. Send and receive iMessages, sync
contacts, stream iOS notifications over Bluetooth from a stock iPhone to a
stock Windows PC. No jailbreak, no iCloud.

Uses the protocols a stock iPhone actually exposes: **MAP** (messaging),
**PBAP** (contacts), **ANCS** (notifications). The daemon runs locally and
exposes a full HTTP API and WebSocket event stream.

The API is stable and usable day-to-day. The React frontend is a WIP and may
break. Notifications are beta.

For the full story behind the project (reverse-engineering the protocols,
building the transport layer, and everything in between), see the
[writeup](https://mundy.sh/blog/adit).

## What works

- SMS/iMessage send and receive via MAP, with live MNS push events
- Contact sync via PBAP, with normalized phone number resolution
- iOS notification streaming and action execution via ANCS (beta)
- Native Windows toasts for incoming iPhone notifications, cleared in either
  direction when dismissed on the phone or on the PC
- Per-app notification muting, and an opt-in notification history
- Optional autostart at logon, configured from a JSON file
- Stable local conversation and message IDs (`th_...` / `msg_...`)
- SQLite cache with background sync, fusion coordinator, raw observation persistence
- REST API with endpoints for messaging, contacts, notifications, sync, health, diagnostics
- WebSocket event stream
- JS, Python, MCP, and Claude Code SDKs
- Learned thread chooser for conversation routing (experimental, off by default)

## What this is not

Not full iMessage parity. No media sync, no Apple conversation IDs, no
reaction/effect support. This works within what Bluetooth MAP/PBAP/ANCS
actually provides.

## Architecture

```
src/Adit.Core          Bluetooth / MAP / PBAP / ANCS interop layer
 |
 +-- Models/            typed C# models mirroring protocol records
 +-- Services/
      +-- MapMessagingService       MAP send, read, folder listing, MNS events
      +-- PbapContactsService       phonebook sync, normalized number resolution
      +-- AncsSession               ANCS notification receive + action execution
      +-- DeviceCatalog             paired device discovery
      +-- PhoneLinkProcessController  Phone Link eviction and process control

src/Adit.Daemon        ASP.NET Core HTTP API, sync engine, SQLite cache
 |
 +-- Program.cs         REST endpoints + WebSocket + static file serving
 +-- Services/
      +-- SqliteCacheStore          messages, contacts, notifications, observations
      +-- DeviceSyncService         background MAP/PBAP sync orchestration
      +-- FusionCoordinator         per-device mutation serialization
      +-- WindowsToastNotifier      ANCS notifications -> Windows toasts

web/                   React 19 + TypeScript + Tailwind v4 + Vite (WIP)
src/Adit.Probe         protocol reverse-engineering lab
sdk/                   JS, Python, MCP server, agent skill
training/              thread chooser ML pipeline
tests/                 core, daemon, and probe tests
docs/                  API reference, architecture, troubleshooting
```

## Prerequisites

- Windows 10/11 with Bluetooth
- iPhone (stock, no jailbreak)
- .NET 10 SDK
- Microsoft **Phone Link** installed

`Adit.Core` directly references internal assemblies from the installed Phone
Link package. If auto-discovery fails, set `PhoneLinkInstallDir` manually:

```powershell
$env:PhoneLinkInstallDir = (Get-AppxPackage Microsoft.YourPhone).InstallLocation
```

## Getting started

The setup flow is still a work in progress. If you get stuck, ask Claude or
Codex.

### Pair via Phone Link first

You must complete iPhone pairing through Phone Link before running adit. Adit
bootstraps from the Link to Windows pairing state.

1. Open **Phone Link** on Windows
2. Follow the **Link to Windows** setup on your iPhone
3. Accept every permission prompt on the iPhone
4. Wait until Phone Link finishes its first sync

Do not start adit until this is done. After pairing, adit takes over. Phone
Link does not need to stay open.

### Build and run

```powershell
dotnet build Adit.sln
cd web && npm install && npm run build && cd ..
dotnet run --project src\Adit.Daemon -- serve
```

The daemon binds to `http://127.0.0.1:5037` (localhost only). The frontend is
served at the same address if `web/dist` was built.

## Windows notifications

Once ANCS is enabled, incoming iPhone notifications are raised as native Windows
toasts, so they land in the notification centre rather than only in the API and
web UI. Dismissing a notification on the phone withdraws its toast on the PC.

Verify delivery without waiting for your phone:

```powershell
dotnet run --project src\Adit.Daemon -- toast-test
```

The daemon runs unpackaged, so on the first toast it registers an
AppUserModelID for itself: a Start Menu shortcut carrying
`System.AppUserModel.ID`, plus an `HKCU\SOFTWARE\Classes\AppUserModelId\Adit.Daemon`
key holding the display name. Windows requires both before it will accept
toasts from an unpackaged process. After that, Adit appears under
**Settings > System > Notifications** like any other app, where you can mute it
or change how it behaves.

Clearing works in both directions: dismissing on the phone withdraws the toast,
and dismissing the toast clears the notification on the phone.

Note that this only applies while the toast is still on screen. Once it rolls
into the notification centre Windows reports it as timed out and stops tracking
it, so clearing it from there later does not reach the phone. A toast that times
out is deliberately left alone in any case, since ignoring a notification is not
a decision to dismiss it. Set `ADIT_ENABLE_REVERSE_CLEAR=false` for one-way only.

Set `ADIT_ENABLE_WINDOWS_TOASTS=false` to keep notifications API-only.

### Muting apps

Notification traffic can be filtered per app, in three degrees:

| Level | Stored and streamed | Toast |
|---|---|---|
| `allow` (default) | yes | yes |
| `quiet` | yes | no |
| `block` | no | no |

ANCS never enumerates installed apps -- it only reveals a bundle identifier when
that app sends something. So the app list is learned, and an app has to notify
once before you can mute it. Same constraint Phone Link has.

```powershell
Invoke-RestMethod http://127.0.0.1:5037/v1/notifications/apps

Invoke-RestMethod -Method Put `
  http://127.0.0.1:5037/v1/notifications/apps/com.burbn.instagram/rule `
  -ContentType application/json -Body '{"level":"quiet"}'
```

Muting an app does not stop messages syncing: `block` suppresses the
notification, but MAP still fetches the messages themselves, so muting Messages
notifications does not delay the messages.

### Notification history

Off by default, because it durably records message content.

```powershell
$env:ADIT_ENABLE_NOTIFICATION_HISTORY = "true"
```

History is append-only and records suppressed notifications too, so you can see
what a mute filtered out. It is a separate log from the live notification cache:
iOS recycles ANCS notification IDs, so the cache overwrites its own rows and
cannot serve as history.

```powershell
Invoke-RestMethod http://127.0.0.1:5037/v1/notifications/history
Invoke-RestMethod -Method Delete http://127.0.0.1:5037/v1/notifications/history
```

Entries older than `ADIT_NOTIFICATION_HISTORY_RETENTION_DAYS` (default 30) are
pruned automatically.

## Configuration file

Environment variables live and die with the shell that set them, and a scheduled
task inherits none of them. For anything you want to persist, use:

```
%LOCALAPPDATA%\Adit\adit.json
```

```json
{
  // comments and trailing commas are accepted
  "defaultNameContains": "iPhone",
  "enableAncsByDefault": true,
  "enableNotificationHistory": false,
}
```

Environment variables still win over the file, so you can always override a
deployed config from a shell. Key names are matched loosely --
`ADIT_ENABLE_ANCS_BY_DEFAULT`, `enableAncsByDefault` and
`enable_ancs_by_default` all refer to the same setting. `/v1/doctor` reports
which file was loaded.

## Run at logon

The daemon only helps while it is running. To start it automatically:

```powershell
.\scripts\install-autostart.ps1
Start-ScheduledTask -TaskName 'Adit Daemon'
```

```powershell
.\scripts\uninstall-autostart.ps1
```

The task runs in your interactive session rather than as a service. That is a
requirement: a task set to run "whether the user is logged on or not" executes in
session 0, which has no desktop, so toasts would never appear. It launches
through a hidden PowerShell host so no console window shows, restarts on
failure, and keeps running on battery and while idle.

Because the task inherits no environment variables, configure it through the
JSON file above.

## Security Model

- The daemon binds to loopback only by default. Remote exposure still requires an explicit external proxy or tunnel.
- Browser-origin checks reject cross-site websocket/event-stream requests and cross-site browser writes to localhost.
- If you set `ADIT_AUTH_TOKEN`, non-browser API clients must send `Authorization: Bearer <token>`.
- The hosted browser UI prompts for the token on first `401` and stores it in browser local storage on that machine.
- WebSocket clients can also authenticate with `?access_token=...` when a client library cannot set headers during the upgrade.

### Verify

```powershell
Invoke-RestMethod http://127.0.0.1:5037/v1/doctor
Invoke-RestMethod http://127.0.0.1:5037/v1/capabilities
```

Quick checks without the full runtime:

```powershell
dotnet run --project src\Adit.Daemon -- devices
dotnet run --project src\Adit.Daemon -- doctor
```

## API

Local REST API. Full reference: [docs/api.md](docs/api.md).

Health and setup:
`GET /v1/status` · `/v1/runtime` · `/v1/capabilities` · `/v1/doctor` · `/v1/setup/guide`

Messaging:
`GET /v1/conversations` · `/v1/conversations/{id}` · `POST /v1/messages/send` · `/v1/sync/now`

Contacts:
`GET /v1/contacts` · `/v1/contacts/search`

Notifications (beta):
`GET /v1/notifications` · `POST /v1/notifications/{uid}/actions/{action}` · `/v1/notifications/enable` · `/v1/notifications/disable`
`GET /v1/notifications/apps` · `PUT /v1/notifications/apps/{appIdentifier}/rule` · `GET|DELETE /v1/notifications/history` · `POST /v1/notifications/{uid}/dismiss`

Real-time:
`GET /v1/ws` (WebSocket) · `/v1/events/recent`

## SDKs

| Surface | Path | Use case |
|---|---|---|
| JavaScript | `sdk/js` | Node client |
| Python | `sdk/python` | Python client |
| MCP Server | `sdk/mcp-server` | Stdio MCP server for agent runtimes |
| Agent Skill | `sdk/claudebot-skill` | Agent instructions |
| Claude Code | `.mcp.json` + `.claude/agents/` | Open repo in Claude Code, approve the `adit` server, ask it to "set this up" |

All SDKs wrap the local daemon API. None speak Bluetooth directly.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `ADIT_CONFIG_PATH` | `%LOCALAPPDATA%\Adit\adit.json` | JSON settings file, read underneath these variables |
| `ADIT_URL` | `http://127.0.0.1:5037` | Daemon bind address (localhost only) |
| `ADIT_AUTH_TOKEN` | unset | Optional bearer token for SDKs, CLI tools, MCP, and other non-browser API clients |
| `ADIT_DEFAULT_NAME_CONTAINS` | `iPhone` | Name filter used to pick the paired phone |
| `ADIT_ENABLE_ANCS_BY_DEFAULT` | `false` | Start ANCS notification streaming automatically |
| `ADIT_AUTO_EVICT_PHONE_LINK` | `true` (post-bootstrap) | Evict Phone Link to claim MAP/PBAP |
| `ADIT_ENABLE_WINDOWS_TOASTS` | `true` | Mirror ANCS notifications into the Windows notification centre |
| `ADIT_ENABLE_REVERSE_CLEAR` | `true` | Dismissing a toast also clears the notification on the phone |
| `ADIT_ENABLE_NOTIFICATION_HISTORY` | `false` | Durably log every notification, including muted ones |
| `ADIT_NOTIFICATION_HISTORY_RETENTION_DAYS` | `30` | How long notification history is kept |
| `ADIT_ENCRYPT_DB_AT_REST` | `true` | Windows EFS encryption for SQLite cache |
| `ADIT_ENABLE_LEARNED_THREAD_CHOOSER` | `false` | Experimental ML thread routing. Weights are stored with [Git LFS](https://git-lfs.com) — run `git lfs pull` after cloning. |
| `ADIT_ENABLE_EXPERIMENTAL_PAIRING_API` | `false` | Native pairing lab endpoints |

## Contributing

Contributions are welcome: bug reports, docs fixes, new SDK wrappers, protocol
research, frontend work, you name it. No contribution is too small.

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup instructions and guidelines.

If you're not sure where to start, the [issue tracker](../../issues) has
questions and feature requests that could use help, and the
[contributing guide](CONTRIBUTING.md#where-help-is-especially-welcome) lists
areas where contributions would have the most impact.

## Docs

- [API reference](docs/api.md)
- [Architecture](docs/architecture.md)
- [Setup troubleshooting](docs/setup-troubleshooting.md)
- [Thread chooser training notes](training/README.md)
- [Contributing](CONTRIBUTING.md)
- [Security policy](SECURITY.md)
- [Code of conduct](CODE_OF_CONDUCT.md)

## License

MIT
