# sync-version.ps1
# Windows PowerShell port of scripts/sync-version.sh.
#
# Resolves the project version from the explicit override, the checkout
# version file, or the latest git tag and synchronises it into:
#   - pkg/buildinfo/VERSION
#   - README.md badge markup
#
# This file is invoked from the Makefile's `sync-version` target on Windows
# because the POSIX shell variant requires `sh` and `perl`, neither of which
# is guaranteed on a stock Windows toolchain.

$ErrorActionPreference = 'Stop'

$RootDir     = (Resolve-Path -Path (Join-Path $PSScriptRoot '..')).Path
$VersionFile = Join-Path $RootDir 'pkg/buildinfo/VERSION'
$ReadmeFile  = Join-Path $RootDir 'README.md'

function Get-CleanVersion {
    param([string]$Value)
    if ($null -eq $Value) { return '' }
    return ($Value -replace '\s', '')
}

$override = Get-CleanVersion $env:VERSION
$version  = $null

if ($override -and $override -ne 'latest') {
    $version = $override -replace '^v', ''
}

if (-not $version -and (Test-Path $VersionFile)) {
    $version = Get-CleanVersion (Get-Content -Raw $VersionFile)
}

if (-not $version -and (Get-Command git -ErrorAction SilentlyContinue)) {
    $latestTag = (& git -C $RootDir tag --sort=-version:refname 2>$null | Select-Object -First 1)
    if ($latestTag) {
        $version = ($latestTag -replace '^v', '').Trim()
    }
}

if (-not $version) {
    Write-Error "sync-version: unable to determine version from $VersionFile or git tags"
    exit 1
}

# Update pkg/buildinfo/VERSION only if changed (avoid spurious mtime churn).
$newContent     = "$version`n"
$currentContent = if (Test-Path $VersionFile) { Get-Content -Raw $VersionFile } else { '' }
if ($currentContent -ne $newContent) {
    Set-Content -Path $VersionFile -Value $newContent -NoNewline
    Write-Host "sync-version: updated pkg/buildinfo/VERSION to $version"
}

# Update README badge markup. Mirrors the perl substitutions in sync-version.sh.
# The badge may still describe a suffixed release (for example the shields.io
# "version-1.5.2--hotfix-success" badge with alt "Version 1.5.2-hotfix"), so
# both substitutions accept an optional suffix before rewriting the badge.
if (Test-Path $ReadmeFile) {
    $readme  = Get-Content -Raw $ReadmeFile
    $updated = [System.Text.RegularExpressions.Regex]::Replace(
        $readme,
        'version-\d+\.\d+\.\d+(?:--[A-Za-z0-9]+)?-success',
        "version-$version-success"
    )
    $updated = [System.Text.RegularExpressions.Regex]::Replace(
        $updated,
        'alt="Version \d+\.\d+\.\d+(?:-[A-Za-z0-9]+)?"',
        "alt=`"Version $version`""
    )
    if ($updated -ne $readme) {
        Set-Content -Path $ReadmeFile -Value $updated -NoNewline
    }
    Write-Host "sync-version: README badge set to $version"
}
