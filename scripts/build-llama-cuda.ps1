# Build llama.cpp static library for Windows (CPU-only)
#
# Note: CUDA on Windows requires MSVC which is incompatible with MinGW CGO.
# Windows builds use CPU-only for local embeddings. Docker/Linux builds support CUDA.
#
# Requirements:
#   - MinGW-w64 (GCC for Windows)
#   - CMake 3.24+
#   - Git
#   - Make (from MinGW or MSYS2)
#
# Usage:
#   .\scripts\build-llama-cuda.ps1 [-Version v1.2.0] [-Clean]
#
# Output:
#   lib\llama\libllama_windows_amd64.a (static library, CPU-only)
#   lib\llama\llama.h, ggml*.h (headers)

param(
    [string]$Version = "v1.2.0",  # Latest stable llama.cpp release tag
    [switch]$Clean
)

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProjectRoot = Split-Path -Parent $ScriptDir
$OutDir = Join-Path $ProjectRoot "lib\llama"
$TmpDir = Join-Path $env:TEMP "llama-cpp-build"
$OriginalDir = Get-Location

Write-Host "[BUILD] llama.cpp $Version for Windows (CPU-only)" -ForegroundColor Cyan
Write-Host "        Output: $OutDir"

# Clean up any previous build directory
if (Test-Path $TmpDir) {
    Write-Host "[CLEAN] Removing previous build directory..." -ForegroundColor Yellow
    Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
}

# Check for MinGW (required for compatibility with Go CGO)
$gcc = Get-Command gcc -ErrorAction SilentlyContinue
if (-not $gcc) {
    Write-Host "[ERROR] MinGW not found. Please install MinGW-w64" -ForegroundColor Red
    Write-Host "        Install via: choco install mingw" -ForegroundColor Red
    Write-Host "        Or: https://www.mingw-w64.org/" -ForegroundColor Red
    exit 1
}
$gccVersion = & gcc --version 2>&1 | Select-Object -First 1
Write-Host "        GCC: $gccVersion" -ForegroundColor Green

# Check for Make
$make = Get-Command make -ErrorAction SilentlyContinue
if (-not $make) {
    Write-Host "[ERROR] Make not found. Please install make (from MinGW or MSYS2)" -ForegroundColor Red
    Write-Host "        Install via: choco install make" -ForegroundColor Red
    exit 1
}
Write-Host "        Make: Found" -ForegroundColor Green

# Create directories
if (-not (Test-Path $OutDir)) {
    New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
}
if (-not (Test-Path $TmpDir)) {
    New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null
}

# Use only the release source verified against the tracked headers.
Set-Location $TmpDir
& git clone --depth 1 --branch $Version https://github.com/ggml-org/llama.cpp.git .
if ($LASTEXITCODE -ne 0 -or (git rev-parse HEAD).Trim() -ne (Get-Content (Join-Path $OutDir "REVISION") -Raw).Trim()) {
    Set-Location $OriginalDir
    throw "Could not verify llama.cpp $Version against lib/llama/REVISION"
}

# Build with MinGW (CPU-only)
Write-Host ""
Write-Host "[BUILD] Building with MinGW (CPU-only)..." -ForegroundColor Cyan

# Configure with CMake
Write-Host "        Configuring with CMake..." -ForegroundColor Yellow
$cmakeArgs = @(
    "-B", "build",
    "-G", "MinGW Makefiles",
    "-DCMAKE_BUILD_TYPE=Release",
    "-DBUILD_SHARED_LIBS=OFF",
    "-DLLAMA_BUILD_TESTS=OFF",
    "-DLLAMA_BUILD_EXAMPLES=OFF",
    "-DLLAMA_BUILD_SERVER=OFF",
    "-DGGML_CUDA=OFF",
    "-DLLAMA_BUILD_APP=OFF",
    "-DLLAMA_BUILD_COMMON=OFF",
    "-DGGML_NATIVE=ON",
    "-DGGML_AVX=ON",
    "-DGGML_AVX2=ON",
    "-DGGML_FMA=ON",
    "-DLLAMA_STANDALONE=OFF",
    "-DLLAMA_BUILD_TOOLS=OFF"
)

& cmake @cmakeArgs
if ($LASTEXITCODE -ne 0) {
    Write-Host "[ERROR] CMake configuration failed!" -ForegroundColor Red
    Set-Location $OriginalDir
    exit 1
}

# Build
Write-Host "        Building with make..." -ForegroundColor Yellow
& cmake --build build --config Release --target llama --target ggml -j $env:NUMBER_OF_PROCESSORS
if ($LASTEXITCODE -ne 0) {
    Write-Host "[ERROR] Build failed!" -ForegroundColor Red
    Set-Location $OriginalDir
    exit 1
}

Write-Host "        Build completed successfully!" -ForegroundColor Green

# Copy all static libraries to output directory (preserving build structure)
Write-Host ""
Write-Host "[LIBS]  Copying libraries..." -ForegroundColor Cyan

# Create directory structure
$buildOutDir = Join-Path $OutDir "windows_amd64_cuda"
if (Test-Path $buildOutDir) {
    Remove-Item -Recurse -Force $buildOutDir
}
New-Item -ItemType Directory -Force -Path $buildOutDir | Out-Null

# Copy entire build directory (preserves library locations for linking)
Write-Host "        Copying build tree..." -ForegroundColor Yellow
Copy-Item -Recurse -Force "$TmpDir\build" $buildOutDir

# Find all static libraries for verification
$libFiles = Get-ChildItem -Path "$buildOutDir\build" -Recurse -Filter "*.a" | 
    Where-Object { $_.Name -match "^(lib|ggml)" }

if ($libFiles.Count -eq 0) {
    Write-Host "[ERROR] No static libraries found" -ForegroundColor Red
    Set-Location $OriginalDir
    exit 1
}

Write-Host "        Copied libraries:" -ForegroundColor Yellow
$libFiles | ForEach-Object { Write-Host "          - $($_.Name)" }

# Calculate total library size
$totalSize = ($libFiles | Measure-Object -Property Length -Sum).Sum / 1MB
Write-Host "        Total library size: $([math]::Round($totalSize, 1)) MB" -ForegroundColor Green

# Verify key libraries exist
$requiredLibs = @("libllama.a", "ggml.a", "ggml-cpu.a", "ggml-base.a")
foreach ($reqLib in $requiredLibs) {
    $found = $libFiles | Where-Object { $_.Name -eq $reqLib -or $_.Name -eq "lib$reqLib" }
    if (-not $found) {
        Write-Host "[ERROR] Required library $reqLib not found!" -ForegroundColor Red
        Write-Host "        Available libraries:" -ForegroundColor Yellow
        $libFiles | ForEach-Object { Write-Host "          - $($_.Name)" }
        Set-Location $OriginalDir
        exit 1
    }
}

# Copy headers
Write-Host ""
Write-Host "[HDRS]  Copying headers..." -ForegroundColor Cyan

# llama.h
$llamaH = Get-ChildItem -Path $TmpDir -Recurse -Filter "llama.h" | 
    Where-Object { $_.DirectoryName -match "include|src" } | 
    Select-Object -First 1
if ($llamaH) {
    Copy-Item $llamaH.FullName $OutDir
    Write-Host "          - llama.h" -ForegroundColor Green
}

# ggml headers
$ggmlHeaders = Get-ChildItem -Path "$TmpDir\ggml\include" -Filter "*.h" -ErrorAction SilentlyContinue
if (-not $ggmlHeaders) {
    $ggmlHeaders = Get-ChildItem -Path "$TmpDir\include" -Filter "ggml*.h" -ErrorAction SilentlyContinue
}
if ($ggmlHeaders) {
    $ggmlHeaders | ForEach-Object {
        Copy-Item $_.FullName $OutDir
        Write-Host "          - $($_.Name)" -ForegroundColor Green
    }
}

# Update VERSION file
$Version | Out-File -FilePath (Join-Path $OutDir "VERSION") -Encoding ASCII -NoNewline

# Return to original directory
Set-Location $OriginalDir

# Cleanup temp directory
Write-Host ""
Write-Host "[CLEAN] Cleaning up temp directory..." -ForegroundColor Cyan
Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue

Write-Host ""
Write-Host "[DONE]  Build complete!" -ForegroundColor Green
Write-Host "        Library: $outputLib (CPU-only)" -ForegroundColor White
Write-Host "        Headers: llama.h, ggml*.h" -ForegroundColor White
Write-Host ""
Write-Host "[NOTE]  Windows builds are CPU-only" -ForegroundColor Yellow
Write-Host "        For GPU acceleration, use Docker on Linux" -ForegroundColor Yellow
Write-Host ""
Write-Host "[NEXT]  Next steps:" -ForegroundColor Cyan
Write-Host "        1. Run: make build" -ForegroundColor White
Write-Host "        2. Download model: make download-bge" -ForegroundColor White
Write-Host "        3. Set: `$env:NORNICDB_EMBEDDING_PROVIDER='local'" -ForegroundColor White
Write-Host "        4. Run: .\bin\nornicdb.exe serve --no-auth" -ForegroundColor White
