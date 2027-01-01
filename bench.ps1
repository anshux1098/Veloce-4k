param(
    [int]$Port = 7000,
    [int]$Runs = 20
)

$ErrorActionPreference = 'Stop'
$base = "http://127.0.0.1:$Port"

function Measure-Endpoint([string]$Url, [int]$Count) {
    $times = @()
    for ($i = 0; $i -lt $Count; $i++) {
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 5 | Out-Null
        $sw.Stop()
        $times += $sw.Elapsed.TotalMilliseconds
    }
    $sorted = $times | Sort-Object
    $p50 = $sorted[[int]($sorted.Count * 0.50)]
    $p95 = $sorted[[int]([Math]::Min($sorted.Count - 1, [Math]::Floor($sorted.Count * 0.95)))]
    [PSCustomObject]@{
        Endpoint = $Url
        P50Ms    = [Math]::Round($p50, 2)
        P95Ms    = [Math]::Round($p95, 2)
        MinMs    = [Math]::Round($sorted[0], 2)
        MaxMs    = [Math]::Round($sorted[-1], 2)
    }
}

$results = @(
    Measure-Endpoint "$base/manifest.json" $Runs
    Measure-Endpoint "$base/health" $Runs
)
$results | Format-Table -AutoSize

$proc = Get-Process -Name 'veloce-4k' -ErrorAction SilentlyContinue
if ($proc) {
    $mb = [Math]::Round($proc.WorkingSet64 / 1MB, 2)
    Write-Host "veloce-4k WorkingSet64: $mb MB" -ForegroundColor Cyan
}
