param(
    [switch]$Lan,
    [switch]$DebugBuild,
    [switch]$NoOpen,
    [int]$Port = 0
)

$ErrorActionPreference = 'Stop'
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ScriptDir

if (-not (Test-Path (Join-Path $ScriptDir 'config.toml'))) {
    New-Item -ItemType Directory -Path (Join-Path $ScriptDir 'data') -Force | Out-Null
    Copy-Item (Join-Path $ScriptDir 'config.example.toml') (Join-Path $ScriptDir 'config.toml')
    Write-Host "[+] Created default config.toml (127.0.0.1:7000)" -ForegroundColor Green
}

if ($Lan) {
    $env:BIND_ADDR = '0.0.0.0'
    if (-not $env:SECRET_KEY) {
        $buf = New-Object byte[] 32
        [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($buf)
        $env:SECRET_KEY = ($buf | ForEach-Object { $_.ToString('x2') }) -join ''
        Write-Host "[+] LAN mode enabled — generated session SECRET_KEY." -ForegroundColor Yellow
    }
}

if ($Port -gt 0) {
    $env:PORT = "$Port"
}

$profileArgs = if ($DebugBuild) { @('build', '--bin', 'veloce-4k') } else { @('build', '--release', '--bin', 'veloce-4k') }
$profileDir = if ($DebugBuild) { 'debug' } else { 'release' }

# On Windows ARM64, ring/rustls requires clang.exe; auto-wire VS LLVM if not already on PATH.
if (-not (Get-Command clang.exe -ErrorAction SilentlyContinue)) {
    $clangCandidates = @(
        "C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Tools\Llvm\ARM64\bin",
        "C:\Program Files\Microsoft Visual Studio\2022\BuildTools\VC\Tools\Llvm\ARM64\bin",
        "C:\Program Files\LLVM\bin"
    )
    foreach ($dir in $clangCandidates) {
        if (Test-Path (Join-Path $dir 'clang.exe')) {
            $env:PATH = "$dir;$env:PATH"
            Write-Host "[+] Added Clang to PATH: $dir" -ForegroundColor DarkGray
            break
        }
    }
}

Write-Host "[*] Building veloce-4k ($profileDir)..." -ForegroundColor Cyan
cargo @profileArgs
if ($LASTEXITCODE -ne 0) {
    throw "Cargo build failed with exit code $LASTEXITCODE"
}

$exePath = Join-Path $ScriptDir "target\$profileDir\veloce-4k.exe"
$runArgs = @()
if ($NoOpen) {
    $runArgs += '--no-open'
} else {
    $runArgs += '--open'
}

& $exePath @runArgs
