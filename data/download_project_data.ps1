# CUS 681 project data downloader (NYC bus speeds + supporting datasets)
# Run from this folder:  powershell -ExecutionPolicy Bypass -File .\download_project_data.ps1
$ErrorActionPreference = "Continue"
$dest = $PSScriptRoot
Set-Location $dest
$today = Get-Date -Format "yyyy-MM-dd"

$files = [ordered]@{
  # --- small supporting files first ---
  "dsny_frequencies.csv"            = "https://data.cityofnewyork.us/api/views/rv63-53db/rows.csv?accessType=DOWNLOAD"
  "floodnet_sensor_metadata.csv"    = "https://data.cityofnewyork.us/api/views/kb2e-tjy3/rows.csv?accessType=DOWNLOAD"
  "floodnet_flood_events.csv"       = "https://data.cityofnewyork.us/api/views/aq7i-eu5q/rows.csv?accessType=DOWNLOAD"
  "noaa_daily_weather_2023_present.csv" = "https://www.ncei.noaa.gov/access/services/data/v1?dataset=daily-summaries&stations=USW00094728,USW00014732,USW00094789&startDate=2023-01-01&endDate=$today&dataTypes=PRCP,SNOW,SNWD,TMAX,TMIN,AWND&format=csv&units=standard&includeStationName=true"
  # --- big files ---
  "mta_bus_speeds_2025_present.csv" = "https://data.ny.gov/api/views/kufs-yh3x/rows.csv?accessType=DOWNLOAD"
  "mta_bus_speeds_2023_2024.csv"    = "https://data.ny.gov/api/views/58t6-89vi/rows.csv?accessType=DOWNLOAD"
  "dot_street_construction_permits_2022_present.csv" = "https://data.cityofnewyork.us/api/views/tqtj-sjs8/rows.csv?accessType=DOWNLOAD"
}

$log = Join-Path $dest "download_log.txt"
"Download started $(Get-Date)" | Out-File $log

foreach ($name in $files.Keys) {
  $out = Join-Path $dest $name
  if ((Test-Path $out) -and ((Get-Item $out).Length -gt 1000)) {
    Write-Host "SKIP (already have) $name" -ForegroundColor Yellow
    continue
  }
  Write-Host "`n=== Downloading $name ===" -ForegroundColor Cyan
  $start = Get-Date
  curl.exe -L --fail --retry 3 --retry-delay 10 -o "$out.part" $files[$name]
  if ($LASTEXITCODE -eq 0) {
    Move-Item -Force "$out.part" $out
    $mb = [math]::Round((Get-Item $out).Length / 1MB, 1)
    $mins = [math]::Round(((Get-Date) - $start).TotalMinutes, 1)
    $msg = "OK   $name  $mb MB  ($mins min)"
    Write-Host $msg -ForegroundColor Green
  } else {
    $msg = "FAIL $name  (curl exit $LASTEXITCODE)"
    Write-Host $msg -ForegroundColor Red
  }
  $msg | Out-File $log -Append
}
"Download finished $(Get-Date)" | Out-File $log -Append
Write-Host "`nAll done. See download_log.txt" -ForegroundColor Cyan
