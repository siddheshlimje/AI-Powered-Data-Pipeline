# Exercise 26 | Olist order replay

Extract these files at the project root beside Dockerfile.spark. Keep your existing Compose files. Use Docker Desktop in Linux container mode and your existing olist-spark:3.5.5 image with scikit-learn 1.8.0. Use only a trusted locally generated Exercise 25 joblib file. This reads the original anomaly run directory, not a downloaded model. No passwords or external broker required. The first Kafka run needs internet for Docker Hub and the Spark connector from Maven Central.

## PowerShell from the project root
- .\run26.ps1 check   (model and local event processing only)
- .\run26.ps1 demo    (runs check, starts broker, creates topic, sends events and drains all available data)
- Get-Content .\data\streaming\latest_demo.json
- .\run26.ps1 drain   (resume at checkpoint, then export all events)
- .\run26.ps1 stop    (stop the lab and preserve volumes)

If script execution is restricted, the following commands run the demo directly in PowerShell, without changing system settings. Stop at any error.

    New-Item -ItemType Directory -Force .\data\streaming
    docker compose -p olist26 -f docker-compose.kafka.yml run --rm -T stream check
    docker compose -p olist26 -f docker-compose.kafka.yml up -d --wait kafka
    docker compose -p olist26 -f docker-compose.kafka.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic olist.orders.v1 --partitions 3 --replication-factor 1
    docker compose -p olist26 -f docker-compose.kafka.yml run --rm -T stream demo
    docker compose -p olist26 -f docker-compose.kafka.yml stop

## Optional continuous mode
After demo, run .\run26.ps1 listen in terminal A. Wait for the Spark query to start. In terminal B run .\run26.ps1 send while the broker is running. Wait for the committed batches. Then .\run26.ps1 report exports all ledger entries to data/streaming/all_events. Stop the listener with Ctrl+C before running stop. Never run two consumers (demo, drain or listen) against the same checkpoint at once.

## What happens
The Spark producer uses the first 100 evaluation orders from Exercise 25 in purchase order. One extra message repeats an event ID, and another has negative freight. A UUID marks each replay as a separate experiment. Only three partition-local offset sequences exist in the single lab topic olist.orders.v1. The first consumer starts at earliest, subsequent runs resume from a Spark checkpoint. Spark reads bounded micro-batches with a target limit of 40 offsets. Python validates each event before scoring with the same log1p transform, forest and reference distribution as Exercise 25. Invalid and duplicate events are audited. A retry of an already committed partition/offset does not create more rows. A repeated event ID at another offset does not trigger another score. New replays intentionally generate new event IDs. Additional Kafka producer retries can increase the duplicate count.

The SQLite ledger and checkpoint share a persistent Docker volume. Keep this volume and broker data together. Do not delete or recreate the topic independently. Each demo exports scored.parquet, duplicate.parquet, invalid.parquet and report.json in data/streaming/<replay_id>. The latest_demo.json file is updated only after validation. In continuous mode run report for a fresh snapshot. For example, inspect invalid.parquet using pandas.read_parquet and look at reason. Keep the raw events and reports out of public Git repositories.

This is a single-broker local exercise with no published Kafka port. It simulates arrivals from the delivered-order subset. It uses a single consumer and driver-side scoring and SQLite for small batches. For higher throughput, use distributed scoring and a transactional shared sink. Scores indicate unusual patterns, not confirmed fraud. Thresholds are taken from the existing model, so zero anomalies in 100 orders is valid.

## Troubleshooting
- Missing latest_anomaly_run.json: run Exercise 25 or restore its original full output directory.
- olist-spark:3.5.5 missing: use the Dockerfile.spark from Exercise 24-B to rebuild the image.
- Check passes but JVM dependency resolution fails: inspect Docker's Maven Central access and proxy configuration. Preserve broker and state volumes.
- Broker unhealthy: docker compose -p olist26 -f docker-compose.kafka.yml logs --tail 80 kafka
- Check topic offsets: docker compose -p olist26 -f docker-compose.kafka.yml exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic olist.orders.v1
