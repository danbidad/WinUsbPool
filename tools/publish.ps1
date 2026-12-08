<#
.SYNOPSIS
    Publishes this repository to GitHub without root-level Markdown.

.DESCRIPTION
    The local repository stays untouched: every root-level Markdown document
    keeps being tracked here. This script builds a throwaway clone of the local
    repository, strips root-level Markdown from its history, and force-pushes the
    result so those documents never appear on GitHub.

    Root-level Markdown excluded from GitHub (any *.md directly in the repo root,
    except README.md). Files under subdirectories, e.g. installer/README.md, are
    kept.

    Usage:
      .\tools\publish.ps1              # publish to GitHub
      .\tools\publish.ps1 -DryRun      # rewrite and verify without pushing

.NOTES
    Rewriting history invalidates the previous commit SHAs. GitHub keeps
    unreachable objects reachable by their old SHA for a while, so a request to
    GitHub Support is still required to drop them from GitHub's caches.

    Requires git-filter-repo (pip install git-filter-repo).
#>

[CmdletBinding()]
param(
    [string]$LocalRepo = '',
    [string]$Remote = 'https://github.com/danbidad/WinUsbPool.git',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'

# $PSScriptRoot is not populated while parameter defaults are evaluated, so the
# repository root is resolved here instead.
if (-not $LocalRepo) {
    $LocalRepo = Split-Path -Parent $PSScriptRoot
}

$Branch = 'main'

# Matches any root-level *.md except README.md. filter-repo matches repository
# relative paths without a leading slash.
$RootMarkdownRegex = '^(?!README\.md$)[^/]+\.md$'

# Additional paths that must not be published. The purge request lists the
# residual commit and blob SHAs, so publishing it would advertise them.
$ExcludedPaths = @(
    'tools/GITHUB-PURGE-REQUEST.md'
)

# Where the throwaway clone is built.
$WorkDir = Join-Path ([System.IO.Path]::GetTempPath()) "winusbpool-publish-$PID"
$PublishRepo = Join-Path $WorkDir 'repo'

function Invoke-Git {
    param(
        [Parameter(Mandatory = $true)][string]$Repo,
        [Parameter(ValueFromRemainingArguments = $true)][string[]]$Arguments
    )

    # PowerShell promotes native stderr to an error record, so relax the
    # preference here and decide success from the exit code.
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $output = & git -C $Repo @Arguments 2>&1
    $exitCode = $LASTEXITCODE
    $ErrorActionPreference = $previousPreference

    if ($exitCode -ne 0) {
        throw "git $($Arguments -join ' ') failed:`n$($output -join "`n")"
    }
    return $output
}

# Make git-filter-repo available; it is not on PATH by default when installed
# with pip --user.
$filterRepoDir = Join-Path $env:APPDATA 'Python\Python314\Scripts'
if (Test-Path $filterRepoDir) {
    $env:PATH = "$filterRepoDir;$env:PATH"
}
if (-not (Get-Command git-filter-repo -ErrorAction SilentlyContinue)) {
    throw 'git-filter-repo is not installed. Run: pip install git-filter-repo'
}

Write-Host "==> Source repo: $LocalRepo" -ForegroundColor Cyan
Write-Host "==> Remote:      $Remote" -ForegroundColor Cyan

try {
    # 1. Build a throwaway single-branch clone. A single-branch clone avoids the
    #    remote-tracking refs that make git filter-repo mix old and new history.
    if (Test-Path $WorkDir) {
        Remove-Item -Recurse -Force $WorkDir
    }
    Write-Host "==> Cloning $Branch" -ForegroundColor Cyan
    # git writes progress to stderr; PowerShell promotes native stderr to an
    # error record, so relax the preference around the call and rely on the
    # exit code instead.
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    & git clone --no-hardlinks --single-branch --branch $Branch $LocalRepo $PublishRepo 2>&1 |
        ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
    $cloneExitCode = $LASTEXITCODE
    $ErrorActionPreference = $previousPreference
    if ($cloneExitCode -ne 0) {
        throw 'git clone failed'
    }

    # 2. Rewrite history so root-level Markdown never appears.
    Write-Host '==> Rewriting history (dropping root Markdown)' -ForegroundColor Cyan
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $filterArgs = @(
        '-C', $PublishRepo, 'filter-repo', '--force',
        '--path-regex', $RootMarkdownRegex
    )
    foreach ($excluded in $ExcludedPaths) {
        $filterArgs += @('--path', $excluded)
    }
    $filterArgs += @('--invert-paths', '--prune-empty', 'never')

    & git @filterArgs 2>&1 |
        ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
    $filterExitCode = $LASTEXITCODE
    $ErrorActionPreference = $previousPreference
    if ($filterExitCode -ne 0) {
        throw 'git filter-repo failed'
    }

    # 3. filter-repo drops the remotes; point the clone back at GitHub.
    Write-Host '==> Restoring remote' -ForegroundColor Cyan
    $existingRemotes = @(Invoke-Git -Repo $PublishRepo remote)
    if ($existingRemotes -contains 'origin') {
        Invoke-Git -Repo $PublishRepo remote remove origin | Out-Null
    }
    Invoke-Git -Repo $PublishRepo remote add origin $Remote | Out-Null

    # 4. Verify the rewrite before anything is pushed.
    $rootMd = @(Invoke-Git -Repo $PublishRepo ls-tree --name-only $Branch) |
        Where-Object { $_ -like '*.md' }
    if ($rootMd -notcontains 'README.md') {
        throw 'README.md is missing from the rewritten tree'
    }
    $unexpected = $rootMd | Where-Object { $_ -ne 'README.md' }
    if ($unexpected) {
        throw "Root Markdown still present in the tree: $($unexpected -join ', ')"
    }

    $historyMd = @(Invoke-Git -Repo $PublishRepo log --all --pretty=format: --name-only --diff-filter=A) |
        Where-Object { $_ -match '^[^/]+\.md$' } |
        Sort-Object -Unique
    $historyUnexpected = $historyMd | Where-Object { $_ -ne 'README.md' }
    if ($historyUnexpected) {
        throw "Root Markdown still present in the history: $($historyUnexpected -join ', ')"
    }

    foreach ($excluded in $ExcludedPaths) {
        $stillPresent = @(Invoke-Git -Repo $PublishRepo log --all --pretty=format: --name-only --diff-filter=A) |
            Where-Object { $_ -eq $excluded }
        if ($stillPresent) {
            throw "Excluded path still present in the history: $excluded"
        }
    }
    Write-Host '==> Verified: only README.md remains as root Markdown' -ForegroundColor Green

    if ($DryRun) {
        Write-Host '==> Dry run: skipping push' -ForegroundColor Yellow
        exit 0
    }

    # 5. Force-push the rewritten branch.
    Write-Host "==> Pushing $Branch (force)" -ForegroundColor Cyan
    Invoke-Git -Repo $PublishRepo push --force origin "$Branch`:$Branch" |
        ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }

    # 6. Push the rewritten tags and drop stale remote tags.
    $localTags = @(Invoke-Git -Repo $PublishRepo tag -l)
    $remoteTags = @((Invoke-Git -Repo $PublishRepo ls-remote --tags origin) |
        ForEach-Object { ($_ -split '\s+')[1] -replace 'refs/tags/', '' } |
        Where-Object { $_ -notlike '*^{}' })

    foreach ($tag in $localTags) {
        Invoke-Git -Repo $PublishRepo push --force origin "refs/tags/$tag" |
            ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
    }
    foreach ($tag in $remoteTags) {
        if ($localTags -notcontains $tag) {
            Write-Host "==> Deleting stale remote tag $tag" -ForegroundColor Yellow
            Invoke-Git -Repo $PublishRepo push --delete origin "refs/tags/$tag" |
                ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
        }
    }

    # 7. Report the final remote state.
    Write-Host '==> Remote refs' -ForegroundColor Cyan
    Invoke-Git -Repo $PublishRepo ls-remote --heads --tags origin |
        ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }

    Write-Host '==> Done. Root Markdown stays local; README.md remains public.' -ForegroundColor Green
}
finally {
    if (Test-Path $WorkDir) {
        Remove-Item -Recurse -Force $WorkDir -ErrorAction SilentlyContinue
    }
}
