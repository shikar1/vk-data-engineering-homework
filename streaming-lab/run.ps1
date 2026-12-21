param([string]$RunId="20261209-051151-212")
$ErrorActionPreference="Stop"
Set-Location $PSScriptRoot
if ($RunId -notmatch '^\d{8}-\d{6}-\d{3}$' -or !(Test-Path "../lakehouse-lab/runs/$RunId/catalog.db")) { throw "Missing lakehouse catalog: $RunId" }
$env:RUN_ID=$RunId
$env:TEST_ID="t"+(Get-Date -Format yyyyMMddHHmmssfff)
$project="devops-$env:TEST_ID"
function Invoke-ComposeChecked {
    docker compose -p $project @args
    if ($LASTEXITCODE -ne 0) { throw "Compose failed: $args" }
}
New-Item -ItemType Directory -Force results | Out-Null
try {
    Invoke-ComposeChecked build job
    Invoke-ComposeChecked up -d --wait kafka
    foreach ($topic in 'vacancies','answers') {
        Invoke-ComposeChecked exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $topic --partitions 1 --replication-factor 1
    }
    Invoke-ComposeChecked run --rm --no-deps -T job | Tee-Object -FilePath "results/$env:TEST_ID.log"
    Invoke-ComposeChecked exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group decision | Out-File "results/$env:TEST_ID/group.txt" -Encoding utf8
    Write-Host "Results: $PSScriptRoot/results/$env:TEST_ID"
} finally {
    docker compose -p $project logs kafka | Out-File "results/$env:TEST_ID-kafka.log" -Encoding utf8
    docker compose -p $project down
}
