param([ValidateSet('demo','send','listen','drain','report','check','stop')][string]$Mode='demo')
$ErrorActionPreference='Stop'
function Invoke-OlistCompose {
    docker compose -p olist26 -f docker-compose.kafka.yml @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed with exit code $LASTEXITCODE" }
}
Push-Location $PSScriptRoot
try {
    if ($Mode -eq 'stop') { Invoke-OlistCompose stop; return }
    New-Item -ItemType Directory -Force -Path .\data\streaming | Out-Null
    if ($Mode -ne 'report' -and !(Test-Path .\data\machine_learning\latest_anomaly_run.json)) {
        throw 'Run Exercise 25 first. Missing data/machine_learning/latest_anomaly_run.json'
    }
    if ($Mode -in 'demo','check') { Invoke-OlistCompose run --rm -T stream check }
    if ($Mode -eq 'check') { return }
    if ($Mode -notin 'report','send') {
        Invoke-OlistCompose up -d --wait kafka
        Invoke-OlistCompose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic olist.orders.v1 --partitions 3 --replication-factor 1
    }
    Invoke-OlistCompose run --rm -T stream $Mode
} finally { Pop-Location }
