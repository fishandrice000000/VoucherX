# bt_windows.py embeds this source in the SYSTEM task, together with its unique $tagName.
$ErrorActionPreference = 'Stop'
$dir = Join-Path (Join-Path $env:ProgramFiles 'BeTherePowerReceipts') $tagName
$null = New-Item -Path $dir -ItemType Directory -Force
$stop = Join-Path $dir 'stop.request'
if (Test-Path -LiteralPath $stop) { exit 0 }
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class BeTherePower {
    [DllImport("kernel32.dll", SetLastError=true)]
    public static extern UInt32 SetThreadExecutionState(UInt32 flags);
}
'@
$id = [guid]::NewGuid().ToString('N')
$utf8 = New-Object Text.UTF8Encoding($false)
function Receipt($phase, $prior) {
    $out = Join-Path $dir ("$phase-$id.json")
    $json = [ordered]@{
        phase=$phase; session=$id; machine=$env:COMPUTERNAME; pid=$PID; task=$tagName;
        at=(Get-Date -Format o); previousExecutionState=[uint32]$prior
    } | ConvertTo-Json -Compress
    [IO.File]::WriteAllText($out + '.tmp', $json, $utf8)
    [IO.File]::Move($out + '.tmp', $out)
}
# ES_CONTINUOUS | ES_SYSTEM_REQUIRED, independent of the display and user power plan.
$previous = [BeTherePower]::SetThreadExecutionState([uint32]2147483649)
if (!$previous) { throw 'Windows rejected the system power request' }
try {
    Receipt 'active' $previous
    while (!(Test-Path -LiteralPath $stop)) { Start-Sleep -Milliseconds 500 }
} finally {
    $released = [BeTherePower]::SetThreadExecutionState([uint32]2147483648)
    if (!$released) { throw 'Windows rejected release of the power request' }
    Receipt 'released' $released
}
