param([Parameter(Mandatory=$true)][string]$RunDirectory)
$ErrorActionPreference = 'Stop'
$sourceRun = (Resolve-Path -LiteralPath $RunDirectory).Path
$runName = Split-Path $sourceRun -Leaf
$archive = $sourceRun + '-tables.zip'
if (-not (Test-Path -LiteralPath $archive)) { throw 'Tables archive not found' }
$restoreParent = Join-Path $PSScriptRoot 'restore-checks'
$restoreRun = Join-Path $restoreParent $runName
if (Test-Path -LiteralPath $restoreRun) { throw 'Restore target already exists; preserve the prior check' }
Expand-Archive -LiteralPath $archive -DestinationPath $restoreRun
$result = docker run --rm --mount "type=bind,source=$PSScriptRoot,target=/app,readonly" --mount "type=bind,source=$restoreParent,target=/runs" --mount "type=bind,source=$archive,target=/tables.zip,readonly" hw-lakehouse:local python /app/verify_delivery.py --run "/runs/$runName" --archive /tables.zip
if ($LASTEXITCODE -ne 0) { throw 'Archive restoration verification failed' }
$result | Set-Content (Join-Path $PSScriptRoot 'evidence/archive_verification.json') -Encoding utf8
$result
