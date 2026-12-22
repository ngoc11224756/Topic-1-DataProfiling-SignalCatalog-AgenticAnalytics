# Setup PySpark 4.0 in the project .venv (replaces PySpark 3.5 + delta-spark).
# Run from anywhere:  powershell -ExecutionPolicy Bypass -File scripts\setup_spark4.ps1
# Steps: 1) check Java 17+ (install Temurin 17 via winget if missing)
#        2) uninstall old pyspark / delta-spark / py4j from .venv
#        3) install project extras (pyspark 4.0.x, pandas < 3, ...) from pyproject.toml
#        4) smoke test a local Spark session

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Get-JavaMajor {
    $out = cmd /c "java -version 2>&1"
    if ($LASTEXITCODE -ne 0 -or -not $out) { return 0 }
    if (($out | Select-Object -First 1) -match 'version "(\d+)') { return [int]$Matches[1] }
    return 0
}

# 1) Java
$major = Get-JavaMajor
Write-Host "Java major version found: $major"
if ($major -lt 17) {
    Write-Host "Java 17+ is required by Spark 4. Installing Temurin 17 with winget..."
    winget install --id EclipseAdoptium.Temurin.17.JDK -e --accept-package-agreements --accept-source-agreements
    $jdk = Get-ChildItem "C:\Program Files\Eclipse Adoptium" -Directory -Filter "jdk-17*" -ErrorAction SilentlyContinue |
           Sort-Object Name -Descending | Select-Object -First 1
    if (-not $jdk) { throw "Java 17 install not found. Install a JDK 17 manually, then run this script again." }
    $env:JAVA_HOME = $jdk.FullName
    $env:Path = "$($jdk.FullName)\bin;$env:Path"
    Write-Host "Using JAVA_HOME=$env:JAVA_HOME (open a NEW terminal later so the system PATH is refreshed)"
}
else {
    Write-Host "Java OK."
}

# 2) + 3) Python packages in .venv
$py = Join-Path $root ".venv\Scripts\python.exe"
if (-not (Test-Path $py)) { throw ".venv not found at $py" }
& $py -m pip uninstall -y pyspark delta-spark py4j
& $py -m pip install --upgrade pip
& $py -m pip install -e ".[etl,eda]"

# 4) Smoke test
$env:PYSPARK_PYTHON = $py
& $py -c "import pyspark; from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[1]').appName('smoke').getOrCreate(); print('PySpark', pyspark.__version__, '| count =', s.range(5).count()); s.stop()"
if ($LASTEXITCODE -ne 0) { throw "Spark smoke test failed" }
Write-Host "Done. PySpark 4 is ready in .venv."
Write-Host "Note: local file writes on native Windows may need winutils/HADOOP_HOME; the pipeline itself runs in Docker."
