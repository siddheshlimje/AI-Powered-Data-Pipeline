# Olist commerce data pipeline

A reproducible study of Brazilian e-commerce orders spanning batch ETL, streaming, model evaluation and Power BI. The central question is whether an order can be traced from a raw CSV to a dashboard total without double counting sales.

## Verified results

The local publisher suite passed 11 tests. A separate check reconciled the Power BI input with the local S3-derived export and publication manifest for feature run `20261225_112254_95371d74`.

| Measure | Result |
|---|---:|
| Source orders | 99,441 |
| Distinct orders represented by validated items | 98,666 |
| Order items | 112,650 |
| Merchandise sales | R$13,591,643.70 |
| Freight | R$2,251,909.54 |
| Merchandise per represented order | R$137.75 |

The item report covers 775 fewer orders than the order source. Investigate that difference with an anti-join before assigning a cause. Payments are aggregated by order before joining to order-level metrics. Joining raw payment rows directly to multiple items could multiply both amounts.

## Architecture

```mermaid
flowchart TD
  CSV[Olist CSVs] --> ETL[Python ETL]
  ETL --> PG[PostgreSQL star schema]
  PG --> Views[SQL analytics views]
  CSV --> Spark[PySpark transformations]
  Spark --> DQ[Validated Parquet]
  DQ --> Summary[Monthly sales summary]
  Summary --> S3[Private S3 snapshot]
  S3 --> SQL[Local SQLite queries]
  SQL --> BI[Power BI]
  CSV --> BI
  DQ --> Features[Feature engineering]
  Features --> Models[Delivery and anomaly models]
  Models --> Reports[Verified run reports]
  Reports --> BI
  Airflow[Airflow batch DAG] -.-> Spark
  Airflow -.-> Models
  Events[Simulated orders] --> Kafka[Kafka]
  Kafka --> Stream[Spark streaming demo]
```

The streaming demo runs separately from the historical batch. The Airflow DAG checks local streaming output. Publishing the S3 snapshot is a separate step.

## Source and setup

Download the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) separately and place its nine CSVs under `data/raw/olist/`. Keep local credentials and generated data outside version control. The development environment uses Python 3.12, Docker Compose and Power BI Desktop on Windows.

### Run the offline tests first

From the project root in PowerShell, with Python 3.12 installed:

```powershell
python -m venv .venv28
.\\.venv28\\Scripts\\python.exe -m pip install -r .\\cloud28\\requirements.txt
.\\.venv28\\Scripts\\python.exe .\\ci30\\run.py --package
```

The suite uses temporary Parquet fixtures and simulated S3 responses. It exercises duplicate and null handling, financial reconciliation, lineage, retry behavior and dashboard validation. The ZIP under `build/` contains the publisher source and tests. It does not include the warehouse, dashboards or datasets.

## Portfolio template

Open `dashboard/portfolio/Olist.pbip` in Power BI Desktop. The four-page template uses a generic local root of `C:\AI-Powered-Data-Pipeline`. Adjust the four Power Query source paths for your installation. Refresh requires the Olist CSVs, the generated monthly export and the verified model reports. No datasets or credentials are included.

This initial portfolio snapshot includes the publisher, tests, CI workflow and Power BI source. The diagram describes the broader local project. Warehouse, orchestration, streaming and model training code are pending separate review.

## Evaluation

In one research run the Random Forest missed all 674 late orders in 19,372 test orders at a 0.5 threshold. Accuracy rounded to 96.52%, illustrating the risk of relying on accuracy for rare outcomes. Anomaly flags require independent review.
