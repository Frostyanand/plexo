param(
    [int]$Port = 11465,
    [int]$IdleExitSec = 0
)

$ErrorActionPreference = "Stop"
[System.Net.WebRequest]::DefaultWebProxy = $null
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ModRoot = (Resolve-Path "$ScriptDir\..").Path
$LogsDir = Join-Path $ModRoot "logs"
if (-not (Test-Path $LogsDir)) { New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null }

$DaemonJs = Join-Path $ModRoot "out-headless\headless\daemon.js"
if (-not (Test-Path $DaemonJs)) {
    & (Join-Path $ScriptDir "setup.ps1") -SkipInstall
}

$ParentWorkspaces = Join-Path (Resolve-Path "$ModRoot\..\..").Path "workspaces"
if (Test-Path $ParentWorkspaces) {
    $wsRoot = Join-Path $ParentWorkspaces "plexo"
} else {
    $wsRoot = $ModRoot
}
$DataDir = Join-Path $wsRoot "data"
$DownloadsDir = Join-Path $wsRoot "downloads"
foreach ($d in @($DataDir, $DownloadsDir)) {
    if (-not (Test-Path $d)) { New-Item -ItemType Directory -Path $d -Force | Out-Null }
}

$PortFile = Join-Path $LogsDir "plexo.port"
$PidFile = Join-Path $LogsDir "plexo.pid"

$scanPorts = @($Port) + @(11465..11472 | Where-Object { $_ -ne $Port })
$alive = $false
foreach ($cand in $scanPorts) {
    try {
        $h = Invoke-RestMethod -Uri "http://127.0.0.1:$cand/health" -TimeoutSec 1 -ErrorAction Stop
        if ($h -and $h.ok -and $h.service -eq "plexo") {
            $Port = $cand
            $alive = $true
            break
        }
    } catch {}
}

if (-not $alive) {
    foreach ($cand in $scanPorts) {
        $inUse = Get-NetTCPConnection -LocalPort $cand -State Listen -ErrorAction SilentlyContinue
        if (-not $inUse) { $Port = $cand; break }
    }
    $nodeExe = (Get-Command node).Source
    $argsList = @(
        "`"$DaemonJs`"",
        "--port", "$Port",
        "--data-dir", "`"$DataDir`"",
        "--downloads-dir", "`"$DownloadsDir`"",
        "--port-file", "`"$PortFile`"",
        "--pid-file", "`"$PidFile`"",
        "--idle-exit-sec", "$IdleExitSec"
    )
    $outLog = Join-Path $LogsDir "plexo-daemon.log"
    $errLog = Join-Path $LogsDir "plexo-daemon.err.log"
    $p = Start-Process -FilePath $nodeExe -ArgumentList $argsList -WorkingDirectory $ModRoot `
        -RedirectStandardOutput $outLog -RedirectStandardError $errLog -WindowStyle Hidden -PassThru
    $p.Id | Set-Content -Path $PidFile -Force
    "$Port" | Set-Content -Path $PortFile -Force

    for ($i = 0; $i -lt 40; $i++) {
        try {
            $h = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/health" -TimeoutSec 1 -ErrorAction Stop
            if ($h -and $h.ok -and $h.service -eq "plexo") { $alive = $true; break }
        } catch {}
        Start-Sleep -Milliseconds 250
    }
    if (-not $alive) {
        throw "plexo daemon failed to start on http://127.0.0.1:$Port. Check $errLog"
    }
}

"$Port" | Set-Content -Path $PortFile -Force
Write-Host "[plexo] Ready on http://127.0.0.1:$Port" -ForegroundColor Green
