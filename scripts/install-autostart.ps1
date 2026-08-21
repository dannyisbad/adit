<#
.SYNOPSIS
    Registers Adit to start automatically at logon.

.DESCRIPTION
    Creates a scheduled task that runs the daemon in the current user's interactive session.

    Running as the signed-in user is a requirement, not a preference. A task configured to run
    "whether the user is logged on or not" executes in session 0, which has no desktop -- Windows
    toasts would never appear and the Bluetooth stack would not see the user's paired devices.

    The task launches the daemon through a hidden PowerShell host so the console window does not
    appear. PowerShell stays in the foreground of the task for the daemon's lifetime, which is what
    lets Task Scheduler notice a crash and restart it.

    A scheduled task inherits none of the environment variables you set in a shell. Configure the
    daemon through its JSON config file instead:

        %LOCALAPPDATA%\Adit\adit.json

.PARAMETER ExecutablePath
    Path to Adit.Daemon.exe. Defaults to the most recent build in this repository.

.PARAMETER TaskName
    Scheduled task name. Defaults to "Adit Daemon".

.PARAMETER StartupDelaySeconds
    Delay after logon before starting, giving the Bluetooth stack time to come up. Defaults to 30.

.EXAMPLE
    .\scripts\install-autostart.ps1

.EXAMPLE
    .\scripts\install-autostart.ps1 -ExecutablePath 'C:\Tools\adit\Adit.Daemon.exe'
#>
[CmdletBinding()]
param(
    [string] $ExecutablePath,
    [string] $TaskName = 'Adit Daemon',
    [int]    $StartupDelaySeconds = 30
)

$ErrorActionPreference = 'Stop'

function Resolve-DaemonExecutable {
    param([string] $Explicit)

    if ($Explicit) {
        if (-not (Test-Path -LiteralPath $Explicit)) {
            throw "No executable at '$Explicit'."
        }
        return (Resolve-Path -LiteralPath $Explicit).Path
    }

    $repoRoot = Split-Path -Parent $PSScriptRoot
    $searchRoot = Join-Path $repoRoot 'src\Adit.Daemon\bin'
    if (-not (Test-Path -LiteralPath $searchRoot)) {
        throw "No build output found. Run 'dotnet build Adit.sln' first, or pass -ExecutablePath."
    }

    # Prefer Release, but fall back to whatever was built most recently.
    $candidate = Get-ChildItem -LiteralPath $searchRoot -Recurse -Filter 'Adit.Daemon.exe' |
        Sort-Object @{ Expression = { $_.FullName -like '*\Release\*' } }, LastWriteTime -Descending |
        Select-Object -First 1

    if (-not $candidate) {
        throw "No Adit.Daemon.exe under '$searchRoot'. Run 'dotnet build Adit.sln' first."
    }

    return $candidate.FullName
}

$exePath = Resolve-DaemonExecutable -Explicit $ExecutablePath
$workingDirectory = Split-Path -Parent $exePath
$identity = "$env:USERDOMAIN\$env:USERNAME"

Write-Host "Executable : $exePath"
Write-Host "Run as     : $identity (interactive session)"
Write-Host "Task name  : $TaskName"

# -WindowStyle Hidden gives PowerShell a hidden console; invoking the daemon with the call
# operator runs it inside that console rather than allocating a visible one of its own.
# Single-quoted with apostrophes doubled, so a '$' or backtick in the path is not expanded at
# task-run time -- both are legal in Windows paths and would otherwise mangle the target.
$launcher = "& '{0}' serve" -f $exePath.Replace("'", "''")
$action = New-ScheduledTaskAction `
    -Execute (Get-Command powershell.exe).Source `
    -Argument ('-NoProfile -NonInteractive -WindowStyle Hidden -Command "{0}"' -f $launcher.Replace('"', '\"')) `
    -WorkingDirectory $workingDirectory

$trigger = New-ScheduledTaskTrigger -AtLogOn -User $identity
if ($StartupDelaySeconds -gt 0) {
    $trigger.Delay = 'PT{0}S' -f $StartupDelaySeconds
}

# Interactive logon type is what keeps the task in the user's desktop session.
$principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited

$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -DontStopOnIdleEnd `
    -StartWhenAvailable `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit ([TimeSpan]::Zero)

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $action `
    -Trigger $trigger `
    -Principal $principal `
    -Settings $settings `
    -Description 'Bridges iPhone messages, contacts and notifications over Bluetooth.' `
    -Force | Out-Null

Write-Host ''
Write-Host "Registered '$TaskName'." -ForegroundColor Green
Write-Host ''
Write-Host 'Start it now with:'
Write-Host "    Start-ScheduledTask -TaskName '$TaskName'"
Write-Host ''
Write-Host 'Remember that a scheduled task does not inherit shell environment variables.'
Write-Host 'Put settings in the config file instead:'
Write-Host ("    {0}\Adit\adit.json" -f $env:LOCALAPPDATA)
Write-Host ''
Write-Host 'Remove it again with:'
Write-Host '    .\scripts\uninstall-autostart.ps1'
