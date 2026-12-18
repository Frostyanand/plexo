$ErrorActionPreference = "Stop"
[System.Net.WebRequest]::DefaultWebProxy = $null
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ModRoot = (Resolve-Path "$ScriptDir\..").Path

$daemonJs = Join-Path $ModRoot "out-headless\headless\daemon.js"
$mcpJs = Join-Path $ModRoot "out-headless\headless\mcp.js"
$cliJs = Join-Path $ModRoot "out-headless\headless\cli.js"

Write-Host "  Daemon Bundle   : $(if (Test-Path $daemonJs) {'OK'} else {'MISSING'})" -ForegroundColor $(if (Test-Path $daemonJs) {'Green'} else {'Red'})
Write-Host "  MCP Bundle      : $(if (Test-Path $mcpJs) {'OK'} else {'MISSING'})" -ForegroundColor $(if (Test-Path $mcpJs) {'Green'} else {'Red'})
Write-Host "  CLI Bundle      : $(if (Test-Path $cliJs) {'OK'} else {'MISSING'})" -ForegroundColor $(if (Test-Path $cliJs) {'Green'} else {'Red'})

$bindingJs = Join-Path $ModRoot "out-headless\main\network\deviceBinding.js"
if (Test-Path $bindingJs) {
    $bOut = & node -e "require('$($bindingJs.Replace('\','/'))').deviceBindingSupported().then(ok => console.log(ok))"
    $col = if ($bOut -eq "true") { "Green" } else { "DarkYellow" }
    Write-Host "  Device Binding  : $bOut" -ForegroundColor $col
}

# Check Windows Connection Manager simultaneous connections setting
try {
    $wcms = Get-ItemProperty -Path "HKLM:\SOFTWARE\Policies\Microsoft\Windows\WcmSvc\GroupPolicy" -ErrorAction SilentlyContinue
    if ($wcms -and $wcms.fMinimizeConnections -eq 1) {
        Write-Host "  Win WCM Policy  : WARN (fMinimizeConnections=1 may drop Wi-Fi when Ethernet is plugged in)" -ForegroundColor Yellow
    } else {
        Write-Host "  Win WCM Policy  : OK" -ForegroundColor Green
    }
} catch {}

$portFile = Join-Path $ModRoot "logs\plexo.port"
$candPorts = @()
if (Test-Path $portFile) {
    $rawP = (Get-Content $portFile -Raw).Trim()
    if ($rawP -match '^\d+$') { $candPorts += [int]$rawP }
}
$candPorts += @(11465..11472 | Where-Object { $_ -notin $candPorts })

$runningUrl = ""
foreach ($p in $candPorts) {
    try {
        $h = Invoke-RestMethod -Uri "http://127.0.0.1:$p/health" -TimeoutSec 2 -ErrorAction Stop
        if ($h -and $h.ok -and $h.service -eq "plexo") {
            $runningUrl = "http://127.0.0.1:$p"
            Write-Host "  Daemon Status   : RUNNING on $runningUrl (pid=$($h.pid), networks=$($h.networksCount), active=$($h.activeTransfers), leases=$($h.activeCoreLeases))" -ForegroundColor Green
            break
        }
    } catch {}
}

if (-not $runningUrl) {
    Write-Host "  Daemon Status   : STOPPED (on-demand via START.bat, MCP_SERVER.bat, or Core)" -ForegroundColor DarkYellow
}
