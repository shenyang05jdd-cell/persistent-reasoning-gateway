param(
    [string]$CodexConfigPath = (Join-Path $env:USERPROFILE '.codex\config.toml'),
    [string]$ProxyBaseUrl = 'http://127.0.0.1:18766/v1',
    [switch]$SkipHealthCheck
)

$ErrorActionPreference = 'Stop'
if (-not (Test-Path -LiteralPath $CodexConfigPath)) {
    throw "Codex config not found: $CodexConfigPath"
}
if ($ProxyBaseUrl -notmatch '^http://127\.0\.0\.1:[0-9]{4,5}/v1$') {
    throw 'ProxyBaseUrl must be a loopback URL such as http://127.0.0.1:18766/v1.'
}

if (-not $SkipHealthCheck) {
    $healthUrl = $ProxyBaseUrl -replace '/v1$', '/health'
    try {
        $health = Invoke-RestMethod -Method Get -Uri $healthUrl -TimeoutSec 3
        if ($health.service -ne 'persistent-work-host-proxy') {
            throw 'the loopback port is occupied by another service'
        }
    }
    catch {
        throw "Host proxy is not ready at $ProxyBaseUrl. Start start-host-proxy.ps1 first, or pass -SkipHealthCheck deliberately. $($_.Exception.Message)"
    }
}

$resolved = (Resolve-Path -LiteralPath $CodexConfigPath).Path
$raw = Get-Content -Raw -LiteralPath $resolved
$sectionPattern = '(?ms)(\[model_providers\.custom\]\s*\r?\n)(.*?)(?=\r?\n\[|\z)'
$match = [regex]::Match($raw, $sectionPattern)
if (-not $match.Success) {
    throw 'Could not find [model_providers.custom] in the Codex config.'
}
$section = $match.Groups[2].Value
if ($section -notmatch '(?m)^\s*base_url\s*=') {
    throw 'The custom provider section has no base_url entry.'
}
$updatedSection = [regex]::Replace($section, '(?m)^\s*base_url\s*=.*$', "base_url = `"$ProxyBaseUrl`"", 1)
$updated = $raw.Substring(0, $match.Index) + $match.Groups[1].Value + $updatedSection + $raw.Substring($match.Index + $match.Length)

$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$backup = "$resolved.$stamp.bak"
Copy-Item -LiteralPath $resolved -Destination $backup -Force
[System.IO.File]::WriteAllText($resolved, $updated, [System.Text.UTF8Encoding]::new($false))
Write-Output "Updated [model_providers.custom].base_url to $ProxyBaseUrl"
Write-Output "Backup: $backup"
Write-Output 'Restart Codex after the host proxy is running.'
