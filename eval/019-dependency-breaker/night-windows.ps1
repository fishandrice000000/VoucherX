param([ValidateSet('check','wake','launch','publish','guard','verify-transfer')][string]$Mode, [string]$Digest)
$ErrorActionPreference='Stop'
$ProgressPreference='SilentlyContinue'
$env:WSL_UTF8='1'
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
$dir=$PSScriptRoot
$prefix=Split-Path -Leaf $dir
$distro='Ubuntu-thinkpad-server-backup'
$state='/home/fishandrice/voucherx-runner/state/'+$prefix
function Log([string]$msg) {
    Add-Content "$dir/$Mode.log" ((Get-Date -Format o)+' '+$msg) -Encoding UTF8
}
function WslJob([string]$op) {
    $out=& wsl.exe -d $distro -u fishandrice --exec /bin/bash "$state/night-run.sh" $op
    if ($LASTEXITCODE){throw "Failed WSL $op, code $LASTEXITCODE"}
    ($out -join '').Trim()
}
function Isolate {
    $names=& wsl.exe --list --running --quiet
    if ($LASTEXITCODE){throw 'Cannot enumerate WSL'}
    foreach($entry in @($names)){
        $name=($entry -replace '[\x00\uFEFF]','').Trim()
        if ($name -and $name -ne $distro){
            & wsl.exe --terminate $name | Out-Null
            if ($LASTEXITCODE){throw "Cannot terminate $name"}
            Log "Terminated $name"
        }
    }
    if ((Get-ScheduledTask -TaskName 'VoucherX-WSL-KeepAlive').State -ne 'Running'){
        Start-ScheduledTask -TaskName 'VoucherX-WSL-KeepAlive'
    }
}
function Guard {
    if ((Get-ScheduledTask -TaskName ($prefix+'-Guard')).State -ne 'Running'){
        Start-ScheduledTask -TaskName ($prefix+'-Guard')
    }
}
try {
    if ($Mode -eq 'publish' -or $Mode -eq 'verify-transfer'){
        if ($Digest -notmatch '^[a-fA-F0-9]{64}$'){throw 'Invalid receipt hash'}
        $dst=if ($Mode -eq 'publish') {"$dir/archive-ok.json"} else {"$dir/transfer-tested.json"}
        $src=if ($Mode -eq 'publish') {"$dir/archive.upload"} else {"$dir/test.upload"}
        if (!(Test-Path $dst)){
            if ((Get-FileHash $src -Algorithm SHA256).Hash -ne $Digest){throw 'Receipt upload mismatch'}
            [IO.File]::Move($src,$dst)
        }
        if ((Get-FileHash $dst -Algorithm SHA256).Hash -ne $Digest){throw 'Published receipt mismatch'}
        Log "Receipt SHA256 $Digest"
        exit 0
    }
    if ($Mode -eq 'check'){
        Isolate
        if ((WslJob check) -ne 'READY'){throw 'Preflight check failed'}
        $job=WslJob preflight
        if ($job -notmatch '^b1-preflight-20261208-[0-9]{8}T[0-9]{6}Z-[a-zA-Z0-9]{6}$'){throw 'Unexpected smoke job'}
        Log $job
        [IO.File]::WriteAllText("$dir/preflight-job",$job)
        exit 0
    }
    if ($Mode -eq 'wake' -or $Mode -eq 'launch'){
        Guard
        Isolate
        if ($Mode -eq 'launch'){
            $job=WslJob launch
            if ($job -notmatch '^b1-night-20261208-[0-9]{8}T[0-9]{6}Z-[a-zA-Z0-9]{6}$'){throw 'Unexpected batch job'}
            Log $job
        } else {Log 'Awake'}
        exit 0
    }
    Add-Type -TypeDefinition @'
using System.Runtime.InteropServices;
public static class VoucherNightPower {
    [DllImport("kernel32.dll")]
    public static extern uint SetThreadExecutionState(uint flags);
}
'@
    if (![VoucherNightPower]::SetThreadExecutionState([uint32]2147483649)){throw 'Sleep inhibitor failed'}
    try {
        Log 'Awake guard started'
        Isolate
        if ((WslJob check) -ne 'READY'){throw 'Wake preflight failed'}
        while (!(Test-Path "$dir/archive-ok.json")){Start-Sleep -Seconds 10}
        $r=Get-Content -Raw "$dir/archive-ok.json" | ConvertFrom-Json
        $job=& wsl.exe -d $distro -u fishandrice --exec /bin/cat "$state/job.name"
        if ($LASTEXITCODE -or $r.job -ne ($job -join '').Trim() -or !$r.sha256_verified -or $r.files -lt 1){
            throw 'Unmatched local archive receipt'
        }
        Log "Archive verified, files=$($r.files) exit=$($r.exit_status) job=$($r.job); hibernating"
        & shutdown.exe /h
        if ($LASTEXITCODE){throw "Hibernate failed $LASTEXITCODE"}
    } finally {[VoucherNightPower]::SetThreadExecutionState([uint32]2147483648) | Out-Null}
} catch {Log $_.Exception.ToString();exit 1}
