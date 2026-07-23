# Download Flink Kafka SQL connector (Windows PowerShell)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$Lib = Join-Path $Root "flink-jobs\lib"
$Ver = "1.18.1"
New-Item -ItemType Directory -Force -Path $Lib | Out-Null
$Out = Join-Path $Lib "flink-sql-connector-kafka-$Ver.jar"
$Url = "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/$Ver/flink-sql-connector-kafka-$Ver.jar"
Write-Host "Downloading $Url"
Invoke-WebRequest -Uri $Url -OutFile $Out
Get-ChildItem $Lib
