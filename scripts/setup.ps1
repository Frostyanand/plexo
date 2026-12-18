param(
    [switch]$SkipInstall
)

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ModRoot = (Resolve-Path "$ScriptDir\..").Path

$nodeCmd = Get-Command node -ErrorAction SilentlyContinue
if (-not $nodeCmd) {
    throw "Node.js 22.13+ is required for plexo."
}
$verRaw = (& node -v).Trim().TrimStart('v')
$verParts = $verRaw.Split('.')
if ([int]$verParts[0] -lt 22 -or ([int]$verParts[0] -eq 22 -and [int]$verParts[1] -lt 13)) {
    throw "Node.js 22.13+ is required (found v$verRaw)."
}

Push-Location $ModRoot
try {
    if (-not $SkipInstall -and (-not (Test-Path (Join-Path $ModRoot "node_modules")) -or -not (Test-Path (Join-Path $ModRoot "node_modules\@modelcontextprotocol\sdk")))) {
        Write-Host "[plexo] Installing dependencies (headless, ignoring Electron binary download)..." -ForegroundColor Cyan
        & npm ci --ignore-scripts
        if ($LASTEXITCODE -ne 0) { throw "npm ci failed" }
        & npx patch-package
        if ($LASTEXITCODE -ne 0) { throw "patch-package failed" }
    }
    Write-Host "[plexo] Building headless TypeScript bundle..." -ForegroundColor Cyan
    & npm run build:headless
    if ($LASTEXITCODE -ne 0) { throw "build:headless failed" }
} finally {
    Pop-Location
}

$LogsDir = Join-Path $ModRoot "logs"
if (-not (Test-Path $LogsDir)) { New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null }

$ParentWorkspaces = Join-Path (Resolve-Path "$ModRoot\..\..").Path "workspaces"
if (Test-Path $ParentWorkspaces) {
    $wsRoot = Join-Path $ParentWorkspaces "plexo"
} else {
    $wsRoot = $ModRoot
}
foreach ($sub in @("data", "downloads")) {
    $p = Join-Path $wsRoot $sub
    if (-not (Test-Path $p)) { New-Item -ItemType Directory -Path $p -Force | Out-Null }
}

Write-Host "[plexo] Setup complete (Node v$verRaw, workspace=$wsRoot)." -ForegroundColor Green
