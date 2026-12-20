#Requires -Version 5.1
# Optional Windows x64 setup for running the Bronze pipeline outside Databricks.
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    $uv = '.\.tools\bootstrap\Scripts\uv.exe'
    if (-not (Test-Path $uv)) { throw 'Run scripts\setup.ps1 first.' }
    $jdk = Join-Path $PWD '.tools\jdk21'
    if (-not (Test-Path -LiteralPath "$jdk\bin\java.exe")) {
        $file = 'OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip'
        $url = "https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/$file"
        $zip = Join-Path $PWD ".tools\$file"
        if (-not (Test-Path -LiteralPath $zip)) {
            Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $zip -TimeoutSec 600
        }
        $expected = 'bbebea1469996b276683c9299c227b294f85c847039c82633218186a4ad4fbf2'
        if ((Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash -ne $expected) {
            throw 'Temurin JDK checksum mismatch.'
        }
        $temp = Join-Path $PWD ('.tools\java-' + [guid]::NewGuid().ToString('N'))
        Expand-Archive -LiteralPath $zip -DestinationPath $temp
        $extracted = @(Get-ChildItem -Directory -LiteralPath $temp)
        if ($extracted.Count -ne 1 -or -not (Test-Path -LiteralPath "$($extracted[0].FullName)\bin\java.exe")) {
            throw 'Unexpected JDK layout.'
        }
        if ((Split-Path -Parent $extracted[0].FullName) -ne $temp -or (Test-Path -LiteralPath $jdk)) {
            throw 'Check the local JDK directories.'
        }
        Move-Item -LiteralPath $extracted[0].FullName -Destination $jdk
    }
    & "$jdk\bin\java.exe" -version
    if ($LASTEXITCODE) { throw 'JDK check failed' }
    & $uv sync --locked --group spark
    if ($LASTEXITCODE) { throw 'Spark install failed' }
    & .\.venv\Scripts\python.exe -c "from databricks_notebooks.shared.local_spark import jars; print(len(jars()), 'verified Spark jars')"
    if ($LASTEXITCODE) { throw 'JAR verification failed' }
} finally {
    Pop-Location
}
