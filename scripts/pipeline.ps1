param(
    [Parameter(Mandatory=$true)]
    [ValidateSet("up", "down", "deploy", "produce", "test", "validate", "status")]
    [string]$Action
)

$ErrorActionPreference = "Stop"

switch ($Action) {
    "up"       { docker compose -f docker/docker-compose.yml --env-file .env up -d }
    "down"     { docker compose -f docker/docker-compose.yml --env-file .env down }
    "status"   { docker exec flink-jobmanager flink list }
    "deploy"   {
        docker cp src/flink/streaming_job.py flink-jobmanager:/opt/flink/streaming_job.py
        docker cp src/flink/streaming_job.py flink-taskmanager:/opt/flink/streaming_job.py
        docker exec flink-jobmanager flink run -d -py /opt/flink/streaming_job.py
    }
    "produce"  {
        $env:PYTHONPATH = "src"
        Start-Process powershell -ArgumentList "-NoExit", "-Command", "`$env:PYTHONPATH='src'; python src/producers/order_producer.py"
        Start-Process powershell -ArgumentList "-NoExit", "-Command", "`$env:PYTHONPATH='src'; python src/producers/payment_producer.py"
    }
    "test"     {
        $env:PYTHONPATH = "src"
        python tests/test_edge_cases.py
    }
    "validate" {
        Get-Content sql/02_validation_queries.sql | docker exec -i ecommerce-postgres psql -U ecommerce_user -d ecommerce_db
    }
}
