# Spark on Windows needs winutils.exe and hadoop.dll for local file IO.
$ErrorActionPreference = "Stop"
$bin = Join-Path $PSScriptRoot "..\tools\hadoop\bin"
New-Item -ItemType Directory -Force -Path $bin | Out-Null
Invoke-WebRequest -Uri "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/winutils.exe" -OutFile (Join-Path $bin "winutils.exe")
Invoke-WebRequest -Uri "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.6/bin/hadoop.dll" -OutFile (Join-Path $bin "hadoop.dll")
Write-Host "Wrote Hadoop Windows binaries to $bin"
