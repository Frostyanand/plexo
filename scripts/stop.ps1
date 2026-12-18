$ErrorActionPreference = "SilentlyContinue"
[System.Net.WebRequest]::DefaultWebProxy = $null
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ModRoot = (Resolve-Path "$ScriptDir\..").Path
$LogsDir = Join-Path $ModRoot "logs"
$PortFile = Join-Path $LogsDir "plexo.port"
$PidFile = Join-Path $LogsDir "plexo.pid"
$stopped = $false

$portsToTry = @()
if (Test-Path $PortFile) {
    $rawP = (Get-Content $PortFile -Raw).Trim()
    if ($rawP -match '^\d+$') { $portsToTry += [int]$rawP }
}
$portsToTry += @(11465..11472 | Where-Object { $_ -notin $portsToTry })

foreach ($p in $portsToTry) {
    try {
        $h = Invoke-RestMethod -Uri "http://127.0.0.1:$p/health" -TimeoutSec 1 -ErrorAction Stop
        if ($h -and $h.service -eq "plexo") {
            Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$p/api/v1/shutdown" -ContentType "application/json" -Body "{}" -TimeoutSec 5 | Out-Null
            $stopped = $true
            Start-Sleep -Milliseconds 400
            break
        }
    } catch {}
}

if (Test-Path $PidFile) {
    $rawPid = (Get-Content $PidFile -Raw).Trim()
    Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
    if ($rawPid -match '^\d+$') {
        $proc = Get-Process -Id ([int]$rawPid) -ErrorAction SilentlyContinue
        if ($proc -and $proc.ProcessName -match '^node') {
            Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue
            $stopped = $true
        }
    }
}

Remove-Item $PortFile -Force -ErrorAction SilentlyContinue
Write-Host "[plexo] Stopped (was_running=$stopped)." -ForegroundColor Green
exit 0
