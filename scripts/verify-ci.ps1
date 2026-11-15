$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$taskChecks = @(
    @('fmt', '--all', '--', '--check'),
    @('clippy', '--workspace', '--all-targets', '--locked', '--', '-D', 'warnings'),
    @('test', '--workspace', '--locked')
)
foreach ($taskArguments in $taskChecks) {
    "cargo $($taskArguments -join ' ')" | Tee-Object -FilePath verification.log -Append
    & cargo @taskArguments 2>&1 | Tee-Object -FilePath verification.log -Append
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
