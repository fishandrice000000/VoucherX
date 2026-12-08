#!/usr/bin/env python3
"""从 thinkpad 管理单轮 BeThere 的 Windows 唤醒、WSL 隔离与延迟休眠。"""
import argparse
import base64
import json
import subprocess
import socket
import time
from datetime import datetime
from pathlib import Path

from zoneinfo import ZoneInfo


WINDOWS_HOST = "qimin@fishandrice-win"
LAUNCHER = """
[Console]::InputEncoding = New-Object Text.UTF8Encoding($false)
[Console]::OutputEncoding = New-Object Text.UTF8Encoding($false)
$ProgressPreference = 'SilentlyContinue'
$ErrorActionPreference = 'Stop'
try { & ([ScriptBlock]::Create([Console]::In.ReadToEnd())) }
catch { [Console]::Error.WriteLine($_.Exception.Message); exit 1 }
"""

PREAMBLE = r"""
if ($env:COMPUTERNAME -ne 'FishAndRice') { throw 'Unexpected Windows host' }
if ([TimeZoneInfo]::Local.GetUtcOffset($at) -ne $at.Offset) { throw 'Windows time zone mismatch' }
$wakeName = 'BeThere-' + $at.ToString('yyyyMMdd-HHmm') + '-Wake'
$keepAlive = 'VoucherX-WSL-KeepAlive'
$runner = 'Ubuntu-thinkpad-server-backup'
$other = 'Ubuntu-24.04'
function TaskInfo ($task) {
    if ($null -eq $task) { return $null }
    $info = Get-ScheduledTaskInfo -TaskName $task.TaskName -TaskPath $task.TaskPath
    $next = if ($info.NextRunTime) { $info.NextRunTime.ToString('o') }
    $last = if ($info.LastRunTime) { $info.LastRunTime.ToString('o') }
    return [ordered]@{
        name=$task.TaskName; state=[string]$task.State; enabled=$task.Settings.Enabled;
        wake=$task.Settings.WakeToRun; principal=$task.Principal.UserId;
        actions=@($task.Actions | ForEach-Object {
            if ($_.Arguments -like '*-EncodedCommand*') { [ordered]@{Execute=$_.Execute; embeddedGuard=$true} }
            else { $_ | Select-Object Execute,Arguments }
        });
        next=$next; last=$last;
        result=$info.LastTaskResult; missed=$info.NumberOfMissedRuns
    }
}
function ConfirmWake {
    $task = Get-ScheduledTask -TaskName $wakeName -TaskPath '\'
    $info = Get-ScheduledTaskInfo -TaskName $wakeName
    if (!$task.Settings.Enabled -or !$task.Settings.WakeToRun -or $task.Settings.DisallowStartIfOnBatteries -or
        @($task.Triggers).Count -ne 1 -or !$task.Triggers[0].Enabled -or $task.Triggers[0].Repetition.Interval -or
        $task.Triggers[0].CimClass.CimClassName -ne 'MSFT_TaskTimeTrigger' -or
        [datetimeoffset]$info.NextRunTime -ne $at -or $task.Principal.UserId -ne 'SYSTEM' -or
        @($task.Actions).Count -ne 1 -or $task.Actions[0].Execute -ne "$env:SystemRoot\System32\schtasks.exe" -or
        $task.Actions[0].Arguments -ne '/Run /TN "VoucherX-WSL-KeepAlive"') {
        throw 'Unexpected wake task definition or next fire time'
    }
    return $task
}
function Distros ($runningOnly) {
    $arguments = @('--list', '--quiet')
    if ($runningOnly) { $arguments += '--running' }
    $lines = & wsl.exe @arguments
    if ($LASTEXITCODE -ne 0) { throw "wsl.exe list failed: $LASTEXITCODE" }
    # wsl.exe redirects UTF-16LE output even on hosts using a UTF-8 console.
    $lines | ForEach-Object { ($_ -replace '\x00','').Trim() } | Where-Object { $_ }
}
$keep = Get-ScheduledTask -TaskName $keepAlive -TaskPath '\'
if ($keep.Actions[0].Arguments -notmatch ('^-d ' + [regex]::Escape($runner) + ' ')) { throw 'Runner identity mismatch' }
"""

GUARD_TOOLS = r"""
$campaign = 'BeThere-' + $at.ToString('yyyyMMdd-HHmm')
$guardName = $campaign + '-Guard'
function GuardFolder($name) {
    Join-Path (Join-Path $env:ProgramFiles 'BeTherePowerReceipts') $name
}
function GuardReceipt($name, $phase) {
    $file = Get-ChildItem -LiteralPath (GuardFolder $name) -Filter ($phase + '-*.json') -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
    if ($file) { Get-Content -Raw -LiteralPath $file.FullName | ConvertFrom-Json }
}
function GuardArgs($name) {
    $agent = "$" + "tagName = '$name'" + [Environment]::NewLine + $agentSource
    '-NoProfile -NonInteractive -EncodedCommand ' + [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($agent))
}
function ArmGuard($name, $probe) {
    $exe = "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe"
    $argument = GuardArgs $name
    $task = Get-ScheduledTask -TaskName $name -TaskPath '\' -ErrorAction SilentlyContinue
    if (!$task) {
        $action = New-ScheduledTaskAction -Execute $exe -Argument $argument
        $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit ([TimeSpan]::Zero)
        $principal = New-ScheduledTaskPrincipal -UserId SYSTEM -LogonType ServiceAccount -RunLevel Highest
        $opts = @{}
        if (!$probe) { $opts.Trigger = New-ScheduledTaskTrigger -Once -At $at.LocalDateTime }
        $task = Register-ScheduledTask -TaskName $name -Action $action -Settings $settings -Principal $principal @opts
    }
    if (@($task.Actions).Count -ne 1 -or $task.Actions[0].Execute -ne $exe -or $task.Actions[0].Arguments -cne $argument -or
        $task.Principal.UserId -ne 'SYSTEM' -or !$task.Settings.Enabled -or $task.Settings.WakeToRun -or
        $task.Settings.DisallowStartIfOnBatteries -or $task.Settings.StopIfGoingOnBatteries -or
        !$task.Settings.StartWhenAvailable -or [Xml.XmlConvert]::ToTimeSpan($task.Settings.ExecutionTimeLimit) -ne [TimeSpan]::Zero) {
        throw 'Unexpected power-guard task definition'
    }
    if (!$probe -and (@($task.Triggers).Count -ne 1 -or $task.Triggers[0].Repetition.Interval -or
        !$task.Triggers[0].Enabled -or $task.Triggers[0].CimClass.CimClassName -ne 'MSFT_TaskTimeTrigger' -or
        [DateTimeOffset]::Parse($task.Triggers[0].StartBoundary) -ne $at)) { throw 'Unexpected guard trigger' }
}
function EnsureGuard($name) {
    if (Test-Path -LiteralPath (Join-Path (GuardFolder $name) 'stop.request')) { throw 'Power guard already released' }
    $task = Get-ScheduledTask -TaskName $name -TaskPath '\'
    if ($task.State -ne 'Running') { Start-ScheduledTask -InputObject $task }
    for ($i=0; $i -lt 24; $i++) {
        $receipt = GuardReceipt $name 'active'
        $task = Get-ScheduledTask -TaskName $name
        if ($task.State -eq 'Running' -and $receipt -and
            ((Get-Process -Id $receipt.pid -ErrorAction SilentlyContinue).ProcessName -eq 'powershell')) { return $receipt }
        Start-Sleep -Milliseconds 300
    }
    throw 'Guard did not acquire a verified power request'
}
function ReleaseGuard($name) {
    $dir = GuardFolder $name
    $null = New-Item -Path $dir -ItemType Directory -Force
    [IO.File]::WriteAllText((Join-Path $dir 'stop.request'), (Get-Date -Format o))
    $task = Get-ScheduledTask -TaskName $name -TaskPath '\' -ErrorAction SilentlyContinue
    if (!$task) { return @{state='not-registered'} }
    $active = GuardReceipt $name 'active'
    for ($i=0; $i -lt 24; $i++) {
        $release = GuardReceipt $name 'released'
        $task = Get-ScheduledTask -TaskName $name -TaskPath '\'
        if ($task.State -ne 'Running') {
            if (!$active) { return @{state='idle'; task=$name} }
            if ($release -and $release.session -eq $active.session) { return $release }
            throw 'Power guard exited without its matching release receipt'
        }
        Start-Sleep -Milliseconds 300
    }
    throw 'Power guard did not acknowledge release'
}
"""

GUARD_ARM = r"""
ArmGuard $guardName $false
$task = Get-ScheduledTask -TaskName $guardName -TaskPath '\'
if ([DateTimeOffset]::Now -ge $at) { EnsureGuard $guardName | ConvertTo-Json -Compress }
else {
    [ordered]@{name=$guardName; state=[string]$task.State; scheduled=$task.Triggers[0].StartBoundary;
        startWhenAvailable=$task.Settings.StartWhenAvailable; wake=$task.Settings.WakeToRun} | ConvertTo-Json -Compress
}
"""

GUARD_PROBE = r"""
$name = $guardName + '-Probe-' + [Guid]::NewGuid().ToString('N')
ArmGuard $name $true
try {
    $active = EnsureGuard $name
    $requests = @(powercfg /requests)
    if (($requests -join ' ') -notmatch 'powershell\.exe') { throw 'Power request invisible to powercfg' }
} finally {
    $released = ReleaseGuard $name
    if ($released.phase -eq 'released' -or $released.state -eq 'idle') {
        Unregister-ScheduledTask -TaskName $name -TaskPath '\' -Confirm:$false
    }
}
[ordered]@{active=$active; requests=$requests; released=$released; requestsAfter=@(powercfg /requests)} | ConvertTo-Json -Depth 5 -Compress
"""

STATUS = r"""
$tasks = @(Get-ScheduledTask -TaskName ('BeThere-' + $at.ToString('yyyyMMdd-HHmm') + '-*') -ErrorAction SilentlyContinue)
[ordered]@{
    at=(Get-Date -Format o); machine=$env:COMPUTERNAME; active=@(Distros $true); installed=@(Distros $false);
    keepAlive=(TaskInfo $keep); tasks=@($tasks | ForEach-Object {TaskInfo $_});
    guardActive=(GuardReceipt $guardName 'active'); guardReleased=(GuardReceipt $guardName 'released');
    powerRequests=@(powercfg.exe /requests);
    idleStandby=@(powercfg.exe /query SCHEME_CURRENT SUB_SLEEP STANDBYIDLE | Select-Object -Last 4);
    idleHibernate=@(powercfg.exe /query SCHEME_CURRENT SUB_SLEEP HIBERNATEIDLE | Select-Object -Last 4);
    unattendedSleep=@(powercfg.exe /qh SCHEME_CURRENT SUB_SLEEP 7bc4a2f9-d8fc-4469-b07b-33eb785aaca0 | Select-Object -Last 4);
    wakeTimers=@(powercfg.exe /waketimers); lastWake=@(powercfg.exe /lastwake);
    hibernateModes=@(powercfg.exe /a); wakeTimerSettings=@(powercfg.exe /query SCHEME_CURRENT SUB_SLEEP RTCWAKE)
} | ConvertTo-Json -Depth 6 -Compress
"""

ISOLATE = r"""
$installed = @(Distros $false)
if ($runner -notin $installed) { throw 'Runner is not installed' }
$before = @(Distros $true)
if ($other -in $before) {
    & wsl.exe --terminate $other | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "wsl.exe terminate failed: $LASTEXITCODE" }
}
$after = @(Distros $true)
if ($other -in $after) { throw 'Non-test distro is still running' }
[ordered]@{target=$other; activeBefore=$before; activeAfter=$after} | ConvertTo-Json -Compress
"""

WAKE = r"""
if ($at -le [DateTimeOffset]::Now) { throw 'Wake time has passed' }
$existing = Get-ScheduledTask -TaskName $wakeName -TaskPath '\' -ErrorAction SilentlyContinue
if (!$existing) {
    $action = New-ScheduledTaskAction -Execute "$env:SystemRoot\System32\schtasks.exe" -Argument '/Run /TN "VoucherX-WSL-KeepAlive"'
    $trigger = New-ScheduledTaskTrigger -Once -At $at.LocalDateTime
    $settings = New-ScheduledTaskSettingsSet -WakeToRun -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 2)
    $principal = New-ScheduledTaskPrincipal -UserId SYSTEM -LogonType ServiceAccount -RunLevel Highest
    Register-ScheduledTask -TaskName $wakeName -Action $action -Trigger $trigger -Settings $settings -Principal $principal | Out-Null
}
TaskInfo (ConfirmWake) | ConvertTo-Json -Depth 5 -Compress
"""

HIBERNATE = r"""
if ($phase -eq 'before') {
    if (($at - [DateTimeOffset]::Now).TotalSeconds -le 120) { throw 'Too close to or past wake time' }
    $null = ConfirmWake
}
$name = $wakeName.Replace('-Wake', '-Hibernate-' + $phase)
$task = Get-ScheduledTask -TaskName $name -TaskPath '\' -ErrorAction SilentlyContinue
if (!$task) {
    # Persist a one-shot action before emitting the SSH response. A retry returns its original task.
    $when = (Get-Date).AddSeconds(45)
    $trigger = New-ScheduledTaskTrigger -Once -At $when
    $action = New-ScheduledTaskAction -Execute "$env:SystemRoot\System32\shutdown.exe" -Argument '/h'
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 2)
    $principal = New-ScheduledTaskPrincipal -UserId SYSTEM -LogonType ServiceAccount -RunLevel Highest
    if ($preview) {
        [ordered]@{preview=$true; name=$name; at=$when.ToString('o'); exe=$action.Execute; args=$action.Arguments;
            principal=$principal.UserId; wake=$settings.WakeToRun; trigger=$trigger.CimClass.CimClassName} | ConvertTo-Json -Compress
        return
    }
    if ($phase -eq 'after') { $released = ReleaseGuard $guardName }
    $task = Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings -Principal $principal
}
if (!$task.Settings.Enabled -or $task.Settings.WakeToRun -or @($task.Actions).Count -ne 1 -or
    $task.Actions[0].Execute -ne "$env:SystemRoot\System32\shutdown.exe" -or $task.Actions[0].Arguments -ne '/h' -or
    @($task.Triggers).Count -ne 1 -or !$task.Triggers[0].Enabled -or $task.Triggers[0].Repetition.Interval -or
    $task.Triggers[0].CimClass.CimClassName -ne 'MSFT_TaskTimeTrigger' -or $task.Principal.UserId -ne 'SYSTEM') {
    throw 'Unexpected hibernate task definition'
}
[ordered]@{hibernate=(TaskInfo $task); release=(GuardReceipt $guardName 'released')} | ConvertTo-Json -Depth 6 -Compress
"""


def parse_wake_at(raw):
    try:
        parsed = datetime.fromisoformat(raw)
        if (parsed.tzinfo is None or parsed.second or parsed.microsecond or
                parsed.utcoffset() != parsed.astimezone(ZoneInfo("Asia/Shanghai")).utcoffset()):
            raise ValueError
        return parsed.isoformat(timespec="minutes")
    except ValueError as error:
        raise argparse.ArgumentTypeError("expected a minute in China Standard Time, e.g. 2026-12-09T07:00+08:00") from error


def wait_hibernate(wake_at, receipt):
    """从已持久化的 Windows 任务回执开始，等待约定时刻后 SSH 端口连续离线。"""
    job = json.loads(receipt.read_text())["hibernate"]
    prefix = "BeThere-" + datetime.fromisoformat(wake_at).strftime("%Y%m%d-%H%M") + "-Hibernate-"
    if job["name"] not in (prefix + "before", prefix + "after") or not job["next"]:
        raise ValueError("回执与本轮休眠任务或执行时刻不符")
    due = datetime.fromisoformat(job["next"]).timestamp()
    if due - time.time() > 120:
        raise ValueError("休眠回执超出本次操作的等待范围")
    connection = subprocess.check_output(["ssh", "-G", WINDOWS_HOST], text=True)
    options = dict(row.split(" ", 1) for row in connection.splitlines() if " " in row)
    target = socket.getaddrinfo(options["hostname"], int(options["port"]), type=socket.SOCK_STREAM)[0][4][:2]
    time.sleep(max(0, due - time.time()) + 3)
    missed = 0
    end = time.monotonic() + 90
    while time.monotonic() < end:
        try:
            with socket.create_connection(target, timeout=3):
                missed = 0
        except OSError:
            missed += 1
        if missed == 2:
            return dict(task=job["name"], due=job["next"], observedAt=datetime.now().astimezone().isoformat(),
                        observation="Windows SSH port unreachable after hibernate trigger")
        time.sleep(3)
    raise RuntimeError("休眠触发后 Windows SSH 端口仍然可达，请核对任务结果和电源事件")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("status", "isolate", "wake", "guard", "release", "guard-probe", "hibernate-before", "hibernate-after", "wait-hibernate"))
    parser.add_argument("--wake-at", required=True, type=parse_wake_at, help="本轮中国标准时间，精确到分钟并带 +08:00")
    parser.add_argument("--preview", action="store_true", help="在 Windows 构造并检查计划休眠动作")
    parser.add_argument("--receipt", type=Path, help="已保存的本轮休眠任务回执")
    args = parser.parse_args()
    if args.command == "wait-hibernate":
        if not args.receipt or args.preview:
            parser.error("wait-hibernate requires --receipt")
        print(json.dumps(wait_hibernate(args.wake_at, args.receipt), ensure_ascii=False, indent=2))
        return
    if args.preview and not args.command.startswith("hibernate-"):
        parser.error("--preview requires hibernate-before or hibernate-after")
    script = f"$at = [DateTimeOffset]::Parse('{args.wake_at}')\n" + PREAMBLE
    source = Path(__file__).with_name("bt_windows_guard.ps1").read_bytes()
    encoded = base64.b64encode(source).decode("ascii")
    script += f"\n$agentSource = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('{encoded}'))\n" + GUARD_TOOLS
    if args.command.startswith("hibernate-"):
        script += "\n$preview = " + ("$true" if args.preview else "$false")
        script += f"\n$phase = '{args.command.split('-')[1]}'\n" + HIBERNATE
    else:
        script += {"status": STATUS, "isolate": ISOLATE, "wake": WAKE, "guard": GUARD_ARM, "guard-probe": GUARD_PROBE,
                   "release": "ReleaseGuard $guardName | ConvertTo-Json -Compress"}[args.command]
    # OpenSSH's Windows command line is short. Stream PowerShell source on stdin and consume both output pipes.
    bootstrap = base64.b64encode(LAUNCHER.encode("utf-16-le")).decode("ascii")
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", WINDOWS_HOST,
           f"powershell.exe -NoLogo -NoProfile -NonInteractive -InputFormat Text -OutputFormat Text -EncodedCommand {bootstrap}"]
    response = subprocess.run(ssh, input=script.encode("utf-8"), capture_output=True, timeout=30)
    if response.returncode:
        raise SystemExit(response.stderr.decode("utf-8", "replace").strip() or f"ssh exit={response.returncode}")
    print(json.dumps(json.loads(response.stdout.decode("utf-8-sig")), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
