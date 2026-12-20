param(
    [string]$ConfigPath = (Join-Path $PSScriptRoot 'host-proxy.json')
)

$ErrorActionPreference = 'Stop'
$pythonCmd = Get-Command python -ErrorAction Stop
$pwork = Join-Path $PSScriptRoot 'pwork.py'

if (-not (Test-Path -LiteralPath $ConfigPath)) {
    throw "host-proxy.json not found at $ConfigPath. Run: python pwork.py proxy-setup"
}
& $pythonCmd.Source $pwork --proxy-config $ConfigPath start
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
