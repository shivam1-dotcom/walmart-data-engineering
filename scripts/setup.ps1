#Requires -Version 5.1
<#
.SYNOPSIS
    Restore the locked Windows development environment and run offline smoke tests.
#>
[CmdletBinding()]
param()

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$uvVersion = '0.14.0'

function Invoke-CheckedCommand {
    param([string]$Program, [string[]]$Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "$Program failed with exit code $LASTEXITCODE."
    }
}

Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
        throw 'Install Git for Windows and restart the terminal.'
    }
    if (-not (Get-Command py -ErrorAction SilentlyContinue)) {
        throw 'Install Python 3.13 with the Windows Python launcher, then restart the terminal.'
    }

    $bootstrapPython = '.\.tools\bootstrap\Scripts\python.exe'
    $uv = '.\.tools\bootstrap\Scripts\uv.exe'
    if (-not (Test-Path -LiteralPath $bootstrapPython)) {
        Invoke-CheckedCommand 'py' @('-3.13', '-m', 'venv', '.tools\bootstrap')
    }
    if (-not (Test-Path -LiteralPath $uv) -or (& $uv --version) -notlike "uv $uvVersion *") {
        Invoke-CheckedCommand $bootstrapPython @(
            '-m', 'pip', 'install', '--disable-pip-version-check', "uv==$uvVersion"
        )
    }

    $syncArgs = @('sync', '--locked', '--no-python-downloads')
    if (Test-Path -LiteralPath '.\.venv\Lib\site-packages\pyspark\__init__.py') {
        $syncArgs += @('--group', 'spark')
    }
    else {
        $syncArgs += @('--group', 'warehouse')
    }
    Invoke-CheckedCommand $uv $syncArgs
    Invoke-CheckedCommand $uv @('pip', 'check', '--python', '.\.venv\Scripts\python.exe')
    if (-not (Test-Path -LiteralPath '.env')) {
        Copy-Item -LiteralPath '.env.example' -Destination '.env'
    }
    Invoke-CheckedCommand '.\.venv\Scripts\python.exe' @('-m', 'pytest', '-q', 'tests/test_setup.py')
    Invoke-CheckedCommand '.\.venv\Scripts\ruff.exe' @('check', 'tests/test_setup.py')

    Write-Host 'Step 1 passed. VS Code interpreter: .venv\Scripts\python.exe'
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
        Write-Host 'Docker is not on PATH. You will need Docker Compose for Airflow later.'
    }
}
finally {
    Pop-Location
}
