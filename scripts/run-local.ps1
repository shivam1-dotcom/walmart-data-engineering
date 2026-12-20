#Requires -Version 5.1
<#
.SYNOPSIS
    Build the local portfolio, stopping on the first failure. No cloud writes.
#>
[CmdletBinding()]
param([switch]$CheckSparkSql)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    & .\scripts\setup.ps1
    & .\scripts\setup-spark.ps1
    $arguments = @('-m', 'scripts.demo')
    if ($CheckSparkSql) { $arguments += '--check-spark-sql' }
    & .\.venv\Scripts\python.exe @arguments
    if ($LASTEXITCODE -ne 0) { throw 'Local pipeline failed. Check the first error above.' }
}
finally {
    Pop-Location
}
