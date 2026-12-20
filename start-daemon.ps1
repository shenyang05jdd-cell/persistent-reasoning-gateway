param(
    [string]$ConfigPath = (Join-Path $PSScriptRoot 'config.json')
)

$ErrorActionPreference = 'Stop'
$pythonCmd = Get-Command python -ErrorAction Stop
$pwork = Join-Path $PSScriptRoot 'pwork.py'

if (Test-Path -LiteralPath $ConfigPath) {
    $cfg = Get-Content -Raw -LiteralPath $ConfigPath | ConvertFrom-Json
    if ([string]$cfg.provider_source -eq 'manual' -and -not [string]::IsNullOrWhiteSpace([string]$cfg.api_key_env)) {
        $envName = [string]$cfg.api_key_env
        if (-not [Environment]::GetEnvironmentVariable($envName, 'Process')) {
            $secret = Read-Host "Enter relay API key for $envName (kept in process memory only)" -AsSecureString
            if ($secret.Length -eq 0) { throw 'API key cannot be empty.' }
            $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secret)
            try {
                [Environment]::SetEnvironmentVariable($envName, [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr), 'Process')
            } finally {
                [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
                $secret.Dispose()
            }
        }
    }
    & $pythonCmd.Source $pwork --config $ConfigPath start --no-proxy
} else {
    & $pythonCmd.Source $pwork start --no-proxy
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
