param(
    [string]$ConfigPath = (Join-Path $PSScriptRoot 'host-proxy.json')
)

$ErrorActionPreference = 'Stop'
$pythonCmd = Get-Command python -ErrorAction Stop
$configResolved = (Resolve-Path -LiteralPath $ConfigPath -ErrorAction Stop).Path
$status = & $pythonCmd.Source (Join-Path $PSScriptRoot 'host_proxy.py') status --config $configResolved 2>$null
if ($LASTEXITCODE -eq 0) {
    Write-Output 'Persistent-work host proxy is already running.'
    Write-Output $status
    return
}

$config = Get-Content -Raw -LiteralPath $configResolved | ConvertFrom-Json
$dataDir = [string]$config.data_dir
if ([string]::IsNullOrWhiteSpace($dataDir)) { throw 'host-proxy.json must define data_dir.' }
if (-not [System.IO.Path]::IsPathRooted($dataDir)) {
    $dataDir = Join-Path (Split-Path -Parent $configResolved) $dataDir
}
New-Item -ItemType Directory -Force -Path $dataDir | Out-Null
$logPath = Join-Path $dataDir 'host-proxy.log'
$errorPath = Join-Path $dataDir 'host-proxy.error.log'
$scriptPath = Join-Path $PSScriptRoot 'host_proxy.py'
$proc = Start-Process -FilePath $pythonCmd.Source -ArgumentList @($scriptPath, 'serve', '--config', $configResolved) -WorkingDirectory $PSScriptRoot -WindowStyle Hidden -RedirectStandardOutput $logPath -RedirectStandardError $errorPath -PassThru
Start-Sleep -Milliseconds 900
$status = & $pythonCmd.Source $scriptPath status --config $configResolved 2>$null
if ($LASTEXITCODE -ne 0) {
    throw "Host proxy did not become ready. Check $logPath and $errorPath. Started PID $($proc.Id)."
}
Write-Output "Persistent-work host proxy is ready (PID $($proc.Id))."
Write-Output $status
