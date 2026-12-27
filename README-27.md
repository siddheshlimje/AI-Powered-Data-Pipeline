# Exercise 27 | Airflow batch orchestration

Extract to the existing project root. Use the same PowerShell directory, Compose project and database volumes as Exercise 18. The worker is a separate olist27 project. No changes to your existing Compose files, Docker socket, execution policy or Airflow image are needed. Assumes Airflow 2.4+ or 3.x with LocalExecutor, /opt/project bind mount and /opt/airflow/dags mapped to airflow/dags. Use the same trusted scripts and local joblib model workflow as Exercises 19–26.

## Start
Run one line at a time. Stop on the first error. If Airflow is already running skip the first command.

    docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
    docker exec olist_airflow airflow version
    docker exec olist_airflow python /opt/project/sql/validate_pipeline.py
    docker compose -p olist27 -f docker-compose.exercise27.yml run --rm worker python exercise27/worker.py --check
    docker compose -p olist27 -f docker-compose.exercise27.yml up -d worker
    docker compose -p olist27 -f docker-compose.exercise27.yml logs --tail 10 worker
    Copy-Item .\exercise27\olist_batch_27.py .\airflow\dags\olist_batch_27.py

Wait for the DAG parser. Visit http://localhost:8080, unpause olist_batch_27, then trigger once. Avoid manual writers or other DAGs updating the same outputs while it runs. If using the CLI instead of the UI, run:

    docker exec olist_airflow airflow dags list-import-errors
    docker exec olist_airflow airflow dags unpause olist_batch_27
    docker exec olist_airflow airflow dags trigger olist_batch_27

## Behavior
The warehouse task executes your read-only checks for the original snapshot including 99,441 orders and 112,650 items. It does not rebuild PostgreSQL. If this fails, review the Exercise 18 DAG and the connection module before proceeding. Spark integration reads the raw CSV files directly using the existing schemas and cleaning functions. The optimized dataset is refreshed before the quality gate. Window analytics consume the integrated snapshot. The remaining models consume the approved quality version. The local stream check calls orders.py check in memory. It does not use a running Kafka broker. Exercise 24-B stays a separate research experiment.

The worker polls data/orchestration every two seconds for a fixed set of job names. Airflow waits for each result and passes small run IDs to the next task. Script logs stay on disk. One worker, one active task and one active run limit local memory pressure. Each script gets 45 minutes. Airflow retries a failed task once after two minutes. A stopped Airflow task can leave an already-running worker job to finish. Confirm worker status before retrying. Repeated training creates new run directories. Spark's previous integrated, optimized and window outputs are overwritten. Back up any versions you need. Keep data/orchestration private and out of Git.

## Inspect
    docker compose -p olist27 -f docker-compose.exercise27.yml logs --tail 30 worker
    Get-ChildItem .\data\orchestration\verified_*.json | Sort-Object LastWriteTime -Descending | Select-Object -First 1 | Get-Content

Compare the feature ID with the verify task for this run. A green DAG confirms pipeline execution and consistent version references. It does not certify model quality. Inspect test_recall and the underlying reports.

## Schedule and stop
After manual success, optionally change schedule=None to schedule="30 20 * * *" in airflow/dags/olist_batch_27.py for 02:00 Asia/Kolkata (20:30 UTC on the previous day). The DAG uses a UTC start_date and catchup=False. The laptop, Docker, worker and scheduler must stay running. The original snapshot is static so daily retraining is optional. Pause the DAG before stopping the worker.

    docker compose -p olist27 -f docker-compose.exercise27.yml stop worker

If you see permission denied, check Docker Desktop sharing for the project directory and the Airflow and worker mounts. On Exercise 26, the listener loads the model once at startup. To use a new model, stop the old listener after committed batches and restart it separately. Do not start two listeners for one checkpoint.
