<#
.SYNOPSIS
    Removes the Adit autostart scheduled task.

.PARAMETER TaskName
    Scheduled task name. Defaults to "Adit Daemon".

.EXAMPLE
    .\scripts\uninstall-autostart.ps1
#>
[CmdletBinding()]
param(
    [string] $TaskName = 'Adit Daemon'
)

$ErrorActionPreference = 'Stop'

$task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
if (-not $task) {
    Write-Host "No scheduled task named '$TaskName'. Nothing to remove."
    return
}

if ($task.State -eq 'Running') {
    Stop-ScheduledTask -TaskName $TaskName
    Write-Host "Stopped '$TaskName'."
}

Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
Write-Host "Removed '$TaskName'." -ForegroundColor Green
Write-Host ''
Write-Host 'This leaves the toast registration in place. To remove that as well:'
Write-Host '    Remove-Item -Path "HKCU:\SOFTWARE\Classes\AppUserModelId\Adit.Daemon" -Recurse'
Write-Host ('    Remove-Item -Path "{0}\Microsoft\Windows\Start Menu\Programs\Adit.lnk"' -f $env:APPDATA)
