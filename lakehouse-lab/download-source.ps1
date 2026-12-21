$ErrorActionPreference = 'Stop'
$containerInfo = (docker inspect rustfs-lab2 | ConvertFrom-Json)[0]
if (-not $containerInfo.State.Running) { throw 'rustfs-lab2 must be running' }
$oldAccess = $env:RUSTFS_ACCESS_KEY
$oldSecret = $env:RUSTFS_SECRET_KEY
try {
    foreach ($name in @('RUSTFS_ACCESS_KEY','RUSTFS_SECRET_KEY')) {
        $entry = $containerInfo.Config.Env | Where-Object { $_.StartsWith($name + '=') } | Select-Object -First 1
        if (-not $entry) { throw "Missing variable $name" }
        [Environment]::SetEnvironmentVariable($name, $entry.Substring($name.Length+1), 'Process')
    }
    $dataPath = Join-Path $PSScriptRoot 'data'
    New-Item -ItemType Directory -Force $dataPath | Out-Null
    $referencePath = Join-Path (Split-Path $PSScriptRoot) 'devops-lab'
    docker run --rm --env RUSTFS_ACCESS_KEY --env RUSTFS_SECRET_KEY --mount "type=bind,source=$referencePath,target=/reference,readonly" --mount "type=bind,source=$PSScriptRoot,target=/app,readonly" --mount "type=bind,source=$dataPath,target=/data" python:3.12-slim python /app/download_source.py
    if ($LASTEXITCODE -ne 0) { throw 'Source download failed' }
}
finally {
    $env:RUSTFS_ACCESS_KEY = $oldAccess
    $env:RUSTFS_SECRET_KEY = $oldSecret
    $containerInfo = $null
    $entry = $null
}
