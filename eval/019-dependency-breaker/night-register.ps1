param([ValidateSet('preflight','arm')][string]$Mode)
$ErrorActionPreference='Stop'
$pfx=Split-Path -Leaf $PSScriptRoot
if ($pfx -ne 'VoucherX-B1-20261208' -or (Get-TimeZone).Id -ne 'China Standard Time'){throw 'Wrong batch or timezone'}
$wake=[DateTime]::ParseExact('2026-12-08 06:00','yyyy-MM-dd HH:mm',$null)
$start=$wake.AddMinutes(5)
if ($wake -le (Get-Date)){throw 'Wake deadline passed'}
$worker=New-ScheduledTaskPrincipal -UserId 'qimin' -LogonType S4U -RunLevel Highest
$system=New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest
$exe=Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
function Action([string]$op){
    New-ScheduledTaskAction -Execute $exe -Argument ('-NoProfile -NonInteractive -ExecutionPolicy Bypass -File "'+$PSScriptRoot+'\night-windows.ps1" '+$op)
}
$settings=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -WakeToRun -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 8) -RestartCount 6 -RestartInterval (New-TimeSpan -Minutes 1)
if ($Mode -eq 'preflight'){
    Register-ScheduledTask -TaskName ($pfx+'-Check') -Action (Action 'check') -Principal $worker -Settings $settings -Force | Out-Null
    Start-ScheduledTask -TaskName ($pfx+'-Check')
    exit 0
}
if (!(Test-Path "$PSScriptRoot/preflight-job") -or !(Test-Path "$PSScriptRoot/transfer-tested.json") -or (Get-ScheduledTaskInfo -TaskName ($pfx+'-Check')).LastTaskResult -ne 0){throw 'Night account preflight missing'}
$guardSettings=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 6 -RestartInterval (New-TimeSpan -Minutes 1)
Register-ScheduledTask -TaskName ($pfx+'-Guard') -Action (Action 'guard') -Principal $worker -Settings $guardSettings -Force | Out-Null
# SYSTEM owns the wake timer. The user's guard owns the WSL session.
$trigger=New-ScheduledTaskAction -Execute (Join-Path $env:SystemRoot 'System32\schtasks.exe') -Argument ('/Run /TN "'+$pfx+'-Guard"')
Register-ScheduledTask -TaskName ($pfx+'-Wake') -Action $trigger -Trigger (New-ScheduledTaskTrigger -Once -At $wake) -Principal $system -Settings $settings -Force | Out-Null
Register-ScheduledTask -TaskName ($pfx+'-Run') -Action (Action 'launch') -Trigger (New-ScheduledTaskTrigger -Once -At $start) -Principal $worker -Settings $settings -Force | Out-Null
foreach ($expected in @(@('Wake',$wake),@('Run',$start))){
    $name=$pfx+'-'+$expected[0]
    $task=Get-ScheduledTask -TaskName $name
    $next=(Get-ScheduledTaskInfo -TaskName $name).NextRunTime
    if ($next -ne $expected[1] -or !$task.Settings.WakeToRun -or $task.State -ne 'Ready'){throw "Bad schedule for $name"}
    "$name $($next.ToString('o')) WakeToRun=$($task.Settings.WakeToRun) principal=$($task.Principal.UserId)"
}
powercfg /waketimers
