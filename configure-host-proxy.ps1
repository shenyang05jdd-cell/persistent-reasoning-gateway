param(
    [string]$CodexConfigPath = (Join-Path $env:USERPROFILE '.codex\config.toml'),
    [int]$Port = 18766,
    [string]$Upstream = ''
)

$ErrorActionPreference = 'Stop'
$pythonCmd = Get-Command python -ErrorAction Stop
$pwork = Join-Path $PSScriptRoot 'pwork.py'

$cmdArgs = @($pwork, '--codex-config', $CodexConfigPath, 'proxy-setup', '--port', $Port)
if (-not [string]::IsNullOrWhiteSpace($Upstream)) {
    $cmdArgs += @('--upstream', $Upstream)
}
& $pythonCmd.Source @cmdArgs
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
