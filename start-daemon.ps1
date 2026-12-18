param(
    [string]$ConfigPath = (Join-Path $PSScriptRoot 'config.json')
)

$ErrorActionPreference = 'Stop'
$pythonCmd = Get-Command python -ErrorAction Stop
$configResolved = (Resolve-Path -LiteralPath $ConfigPath -ErrorAction Stop).Path
$config = Get-Content -Raw -LiteralPath $configResolved | ConvertFrom-Json
$keyEnvName = [string]$config.api_key_env
 $useCodexProvider = [string]$config.provider_source -eq 'codex_config'
if (-not $useCodexProvider -and [string]::IsNullOrWhiteSpace($keyEnvName)) {
    throw 'config.json must define api_key_env (the environment variable name, not the key value).'
}
$existing = & $pythonCmd.Source (Join-Path $PSScriptRoot 'daemon.py') status --config $configResolved 2>$null
if ($LASTEXITCODE -eq 0) {
    Write-Output 'Persistent-work daemon is already running.'
    Write-Output $existing
    return
}

$oldConfig = [Environment]::GetEnvironmentVariable('PWORK_CONFIG', 'Process')
$oldKey = if ($useCodexProvider) { $null } else { [Environment]::GetEnvironmentVariable($keyEnvName, 'Process') }
$secret = $null
$bstr = [IntPtr]::Zero
$plain = $null

try {
    [Environment]::SetEnvironmentVariable('PWORK_CONFIG', $configResolved, 'Process')
    if (-not $useCodexProvider) {
        $secret = Read-Host "Enter relay API key for $keyEnvName (kept in process memory only)" -AsSecureString
        if ($secret.Length -eq 0) { throw 'API key cannot be empty.' }

        $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secret)
        $plain = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
        [Environment]::SetEnvironmentVariable($keyEnvName, $plain, 'Process')
    }

    $scriptPath = Join-Path $PSScriptRoot 'daemon.py'
    $argsLine = '"' + $scriptPath + '" serve'
    $proc = Start-Process -FilePath $pythonCmd.Source -ArgumentList $argsLine -WorkingDirectory $PSScriptRoot -WindowStyle Hidden -PassThru
    Start-Sleep -Milliseconds 900
    $status = & $pythonCmd.Source $scriptPath status --config $configResolved 2>$null
    if ($LASTEXITCODE -ne 0) {
        throw "Daemon did not become ready. Check daemon.log under the configured data_dir. Started PID $($proc.Id)."
    }
    Write-Output "Persistent-work daemon is ready (PID $($proc.Id))."
    Write-Output $status
}
finally {
    if (-not $useCodexProvider) {
        [Environment]::SetEnvironmentVariable($keyEnvName, $oldKey, 'Process')
    }
    [Environment]::SetEnvironmentVariable('PWORK_CONFIG', $oldConfig, 'Process')
    if ($bstr -ne [IntPtr]::Zero) {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    }
    if ($secret) { $secret.Dispose() }
    $plain = $null
}
