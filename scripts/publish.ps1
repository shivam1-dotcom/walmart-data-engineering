#Requires -Version 5.1
<#
.SYNOPSIS
    Publish committed main to the signed-in user's private GitHub repository.
.DESCRIPTION
    Creates a private repository on first use. Never force-pushes.
    Pass -NonInteractive to fail instead of starting an interactive GitHub login.
#>
[CmdletBinding()]
param([switch]$NonInteractive)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$oldPath = $env:Path
$oldPrompt = $env:GIT_TERMINAL_PROMPT
$oldGhHost = $env:GH_HOST

function Invoke-GitChecked {
    & git @args
    if ($LASTEXITCODE -ne 0) { throw 'Git command failed. Review the output above.' }
}

function Invoke-GitHubChecked {
    & $gh @args
    if ($LASTEXITCODE -ne 0) { throw 'GitHub CLI command failed. Review the output above.' }
}

Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    $env:GH_HOST = $null
    $gh = if (Test-Path -LiteralPath '.\.tools\gh\bin\gh.exe') {
        (Resolve-Path -LiteralPath '.\.tools\gh\bin\gh.exe').Path
    } else {
        (Get-Command gh.exe -ErrorAction Stop).Source
    }
    $env:Path = (Split-Path -Parent $gh) + ';' + $env:Path
    if ((Invoke-GitChecked branch --show-current) -ne 'main') {
        throw 'Check out the main branch before publishing.'
    }
    if (Invoke-GitChecked status --porcelain) {
        throw 'Review and commit pending changes before publishing.'
    }
    $files = Invoke-GitChecked log --format= --name-only main
    $private = '(^|/)(\.env($|\.(?!example$))|\.tools/|\.local/|\.venv/|profiles\.yml$|.*\.(pass|pem|key)$)'
    if ($files -match $private) { throw 'Local settings or credentials detected in history.' }

    & $gh auth status --hostname github.com --active | Out-Null
    if ($LASTEXITCODE -ne 0) {
        if ($NonInteractive) { throw 'Sign in with GitHub CLI first.' }
        Invoke-GitHubChecked auth login --hostname github.com --web --git-protocol https --skip-ssh-key
    }
    $env:GH_HOST = 'github.com'
    $env:GIT_TERMINAL_PROMPT = '0'
    $owner = Invoke-GitHubChecked api user --jq .login
    if ($owner -notmatch '^[a-z0-9-]+$') { throw 'Unexpected personal GitHub account.' }
    $repo = "$owner/walmart-data-engineering"
    $url = "https://github.com/$repo"
    $hasOrigin = @(Invoke-GitChecked remote) -contains 'origin'
    if ($hasOrigin) {
        $pushUrls = @(Invoke-GitChecked remote get-url --push --all origin)
        if ($pushUrls.Count -ne 1 -or $pushUrls[0] -notin @($url, "$url.git")) {
            throw 'Origin does not match the current personal GitHub account.'
        }
    } else {
        Invoke-GitHubChecked repo create $repo --private --description 'Synthetic retail data engineering with PostgreSQL, Databricks, dbt and Airflow'
    }
    $info = Invoke-GitHubChecked api "repos/$repo" | ConvertFrom-Json
    if (-not $info.private -or $info.full_name -ne $repo) {
        throw 'Expected a private repository owned by the signed-in account.'
    }
    if (-not $hasOrigin) { Invoke-GitChecked remote add origin "$url.git" }
    Invoke-GitChecked -c 'credential.helper=' -c 'credential.helper=!gh auth git-credential' push -u origin main
    $head = Invoke-GitChecked rev-parse HEAD
    $remote = Invoke-GitHubChecked api "repos/$repo/git/ref/heads/main" --jq .object.sha
    if ($remote -ne $head) { throw 'GitHub main does not match local HEAD.' }
    Write-Host "Verified private repository $url at $head"
}
finally {
    $env:Path = $oldPath
    $env:GH_HOST = $oldGhHost
    $env:GIT_TERMINAL_PROMPT = $oldPrompt
    Pop-Location
}
