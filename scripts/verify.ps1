$ErrorActionPreference = 'Stop'
$taskRoot = Split-Path -Parent $PSScriptRoot
Push-Location $taskRoot
try {
    & "$PSScriptRoot\cargo-local.ps1" -CargoArgs @('fmt', '--all', '--', '--check')
    if ($LASTEXITCODE -ne 0) { throw 'Formatting check failed' }
    & "$PSScriptRoot\cargo-local.ps1" -CargoArgs @('clippy', '--workspace', '--all-targets', '--locked', '--', '-D', 'warnings')
    if ($LASTEXITCODE -ne 0) { throw 'Clippy failed' }
    & "$PSScriptRoot\cargo-local.ps1" -CargoArgs @('test', '--workspace', '--locked')
    if ($LASTEXITCODE -ne 0) { throw 'Tests failed' }
} finally {
    Pop-Location
}
