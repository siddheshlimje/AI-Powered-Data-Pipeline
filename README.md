# Olist | E-commerce data pipeline

**Siddhesh Limje · Data engineering portfolio**

[![Python](https://img.shields.io/badge/Python-3.12-28577D)](#run-the-offline-tests)
![PySpark](https://img.shields.io/badge/PySpark-3.5.5-B74618)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Warehouse-315B86)
![Airflow](https://img.shields.io/badge/Airflow-Orchestration-087B73)
![Kafka](https://img.shields.io/badge/Kafka-Streaming-27394B)
![Power BI](https://img.shields.io/badge/Power_BI-4_pages-F2C811)

How can a dashboard show **98,666 orders** while the warehouse holds **99,441**? The sales report counts distinct orders represented by validated items. The delivery report starts with every order. This pipeline keeps those populations separate and reconciles merchandise and freight down to the cent.

[Architecture](#architecture) · [Warehouse and SQL](docs/warehouse.md) · [Dashboard gallery](docs/gallery.md) · [Model evaluation](#model-evaluation) · [Setup](docs/runbook.md)

![Olist executive overview showing sales, orders, items and freight with monthly trends](docs/power-bi/executive.png)

## Results

| Metric | Observed result | Definition |
|---|---:|---|
| Order items | 112,650 | One row per order and item number |
| Merchandise | R$13,591,643.70 | Sum of item prices, excluding freight |
| Freight | R$2,251,909.54 | Sum of item freight charges |
| Merchandise per order | R$137.75 | Total merchandise divided by 98,666 represented orders |
| On-time deliveries | 93.23% | 89,936 on time out of 96,470 scored deliveries |
| Orders outside delivery scoring | 2,971 | Missing a usable comparison or outside delivered status |

The sales and delivery counts differ by 775. The [warehouse checks](docs/warehouse.md) distinguish orders without warehouse items from any differences introduced by downstream validation.

## Architecture

```mermaid
flowchart TD
    Source[Olist CSV files] --> ETL[Python transformations]
    ETL --> Warehouse[PostgreSQL warehouse]
    Warehouse --> Views[SQL analytics views]
    Source --> Spark[PySpark integration and windows]
    Spark --> Gate[Data quality checks]
    Gate --> Valid[Validated Parquet]
    Valid --> Summary[Monthly aggregates]
    Summary --> S3[Private S3 snapshot]
    S3 --> Local[Checksum verification and local SQLite]
    Local --> BI[Power BI]
    Source --> BI
    Valid --> Features[Order features]
    Features --> ML[Delivery and anomaly models]
    ML --> Reports[Verified run reports]
    Reports --> BI
    Scheduler[Airflow batch DAG] -.-> Spark
    Scheduler -.-> ML
    Events[Simulated order events] --> Kafka[Kafka]
    Kafka --> Stream[Spark streaming demo]
```

The manual Airflow DAG `olist_batch_27` validates an existing warehouse, coordinates Spark and ML tasks through a local worker, and checks that run IDs match. The streaming demo uses simulated events. The batch DAG's local stream check does not prove a live Kafka broker is running. S3 publication is a separate step.

## Engineering choices

- **Prevent join multiplication.** Payments are aggregated to one row per order before joining. An order with three items and two payments would otherwise produce six rows.
- **Keep money exact.** The publisher checks nonnegative prices and freight, aggregates integer cents and reconciles totals before writing Parquet.
- **Make retries auditable.** Run-specific object keys, conditional writes and SHA-256 comparisons protect a published snapshot. The manifest is written last.
- **Keep results traceable.** Quality, feature, delivery and anomaly run IDs tie the model report to a verified batch.

## What the dashboards reveal

| Products and sellers | Delivery and logistics |
|---|---|
| [![Product categories and seller rankings](docs/power-bi/sellers.png)](docs/power-bi/sellers.png) | [![Delivery trends and destination performance](docs/power-bi/delivery.png)](docs/power-bi/delivery.png) |
| Health Beauty led sales at 9.26%. Bed Bath Table sold more units, 11,115 versus 9,670. | São Paulo had more late deliveries than Rio de Janeiro, 1,820 versus 1,495, but a lower late rate, 4.49% versus 12.11%. |

## Model evaluation

Random Forest ranked first on validation PR-AUC. Its performance deteriorated on the later test period.

| Validation model | PR-AUC | ROC-AUC | Precision | Recall |
|---|---:|---:|---:|---:|
| Random Forest | 0.0926 | 0.6356 | 11.91% | 10.63% |
| Logistic Regression | 0.0794 | 0.6293 | 7.71% | 25.47% |
| Gradient Boosted Trees | 0.0633 | 0.5531 | 6.49% | 44.86% |

**Deployment decision — research only.** At the 0.5 threshold the selected model missed all 674 late deliveries among 19,372 test orders. Its only alert was a false positive. Always predicting on time would have classified one more order correctly. Test PR-AUC was 0.0383 and ROC-AUC was 0.5052.

The separate anomaly model flagged **210 orders** for review. There are no confirmed fraud labels in this result. [Inspect the model dashboard and confusion matrix](docs/gallery.md#ai-and-anomalies).

## Run the offline tests

From the project root with Python 3.12 on Windows, run these commands in PowerShell. Only the dependency installation requires package downloads.

```powershell
python -m venv .venv28
.\.venv28\Scripts\python.exe -m pip install "pandas==2.2.3" "pyarrow>=18,<26"
.\.venv28\Scripts\python.exe .\ci30\run.py --package
```

The recorded local run passed **11 tests** using synthetic data and simulated S3 responses. A separate local check reconciled the dashboard CSV against the S3-derived export and manifest. The [GitHub Actions workflow](.github/workflows/olist30.yml) skips private repositories. The observed hosted job was skipped.

For the full data prerequisites, report refresh steps and deployment limits, see the [runbook](docs/runbook.md). The [Power BI project](dashboard/portfolio/Olist.pbip) requires its adjacent report and semantic model folders.

## Next experiments

1. Compare month-by-month feature distributions against the large shift in late-delivery prevalence.
2. Evaluate seller and route history using only outcomes available at purchase time. Select thresholds against a defined review capacity.
3. Reproduce the full pipeline in a fresh environment and add integration checks for PostgreSQL and Kafka before enabling automated deployment.

Data source · [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Obtain the CSVs separately under the dataset terms.
