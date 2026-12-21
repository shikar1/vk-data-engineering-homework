param([Parameter(Mandatory=$true)][string]$Csv, [switch]$Synthetic, [switch]$SkipBuild)
$ErrorActionPreference = 'Stop'
$sourceFile = (Resolve-Path -LiteralPath $Csv).Path
$project = $PSScriptRoot
$reference = Join-Path (Split-Path $project) 'devops-lab'
$runName = Get-Date -Format 'yyyyMMdd-HHmmss-fff'
if ($Synthetic) { $runName = 'SYNTHETIC-' + $runName }
$runs = Join-Path $project 'runs'
New-Item -ItemType Directory -Force -Path $runs | Out-Null
if (-not $SkipBuild) {
    docker build -t hw-lakehouse:local $project
    if ($LASTEXITCODE -ne 0) { throw 'Docker build failed' }
}
$dockerArgs = @('run','--rm','--cpus','2','--memory','6g',
    '--mount',"type=bind,source=$sourceFile,target=/input/source.csv,readonly",
    '--mount',"type=bind,source=$reference,target=/reference,readonly",
    '--mount',"type=bind,source=$project,target=/app,readonly",
    '--mount',"type=bind,source=$runs,target=/runs",
    'hw-lakehouse:local','python','pipeline.py','--csv','/input/source.csv',
    '--reference','/reference','--output',"/runs/$runName")
if ($Synthetic) { $dockerArgs += '--synthetic' }
& docker @dockerArgs 2>&1 | Tee-Object -FilePath (Join-Path $runs "$runName.log")
if ($LASTEXITCODE -ne 0) { throw 'Pipeline failed; inspect log and status.json' }
Write-Host "Results: $runs\$runName"
