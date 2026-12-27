# Local setup and report refresh

[Overview](../README.md) · [Power BI gallery](gallery.md) · [Warehouse checks](warehouse.md)

## Choose the smallest run

The gallery works without a database, AWS account or Power BI installation. The publisher tests use temporary fixtures. A complete batch needs a populated warehouse and local data. None of the commands below require a cloud deployment.

### Test the publisher on Windows

From the repository root, create the environment only if it is missing. Install dependencies once with internet access.

```powershell
if (!(Test-Path .\.venv28\Scripts\python.exe)) { python -m venv .venv28 }
$python = ".\.venv28\Scripts\python.exe"
& $python -m pip install "pandas==2.2.3" "pyarrow>=18,<26"
& $python .\ci30\run.py --package
```

Look for the test summary and `PACKAGE PASSED`. This builds `build/olist-publisher.zip`. The test suite simulates S3. The recorded dashboard reconciliation used feature run `20261225_112254_95371d74`. To repeat that check when the corresponding local export, manifest and report input are available, run the following.

```powershell
& $python .\ci30\run.py --dashboard --package
```

A clean checkout does not include those inputs. Keep local data, credentials, model binaries, logs and Power BI caches out of Git.

## Reproduce a batch on a configured machine

1. Put the original Olist CSVs in `data/raw/olist/`. Configure PostgreSQL and the local SQLAlchemy `engine` in `sql/database_connection.py`. Build and load the warehouse before starting the batch. Check the [sales and order totals](warehouse.md).
2. Configure the local Airflow Compose file from the example if needed. Supply the password and database URL locally. Start the existing Airflow stack. Confirm the project is mounted at `/opt/project` and the Airflow user can write to `data/orchestration`.
3. Make sure `exercise27/olist_batch_27.py` is present in the mounted DAG directory as `airflow/dags/olist_batch_27.py`. With Docker running, check the environment and start one worker. Stop at the first error.

```powershell
docker exec olist_airflow python /opt/project/sql/validate_pipeline.py
docker compose -p olist27 -f docker-compose.exercise27.yml run --rm worker python exercise27/worker.py --check
docker compose -p olist27 -f docker-compose.exercise27.yml up -d worker
docker compose -p olist27 -f docker-compose.exercise27.yml logs --tail 10 worker
```

Back up any integrated, optimized and window outputs you need to retain. Trigger `olist_batch_27` once in [local Airflow](http://localhost:8080). Wait for the verify task and compare its feature ID with the new `data/orchestration/verified_*.json`. Avoid concurrent writers. A verified run confirms artifact consistency. Evaluate predictive quality separately.

## Refresh the four-page report

Open `dashboard/portfolio/Olist.pbip` alongside its report and semantic model folders. In Power BI Desktop choose **Home → Transform data**. Replace the sample root `C:\AI-Powered-Data-Pipeline` in the source steps with the actual local project folder.

| Query | Required local input |
|---|---|
| MonthlySales | `dashboard/data/monthly_sales.csv` from the matching monthly export |
| ItemSales | Orders, order items, sellers, products and category translation CSVs |
| Deliveries | Orders and customers CSVs |
| Evaluation | Verified run JSON and associated reports under `data/machine_learning/model_runs/` |

Choose **Close & Apply → Refresh**. Clear all slicers and compare the original snapshot with the totals in the gallery. Confirm that calculated objects refresh, the validation chart renders and the model run ID matches the intended run. If the report has fewer than four tabs, check which project file you opened.

## Optional cloud path

The recorded cloud run used a private S3 snapshot. A local preview can use the existing verified batch with `cloud28/publish.py` without the upload flag. Keep cloud operations disabled for a zero-spend walkthrough. A preview alone cannot reproduce the S3-derived dashboard verification. The live Kafka demonstration also runs separately from the batch.
