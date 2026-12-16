# Azure Retail Lakehouse (Olist)

An end-to-end **medallion lakehouse on Microsoft Azure** built on the public Olist Brazilian e-commerce dataset
(~100k orders, 1M+ geolocation rows). Raw CSVs land in **Azure Data Lake Storage Gen2**, and an
**Azure Databricks** notebook turns them into clean Delta tables and a **star schema** ready for reporting,
with automated data quality checks. Since v2.0, **Azure Data Factory** runs the pipeline on a daily schedule,
with a retry and an email alert if a run fails.

## Problem statement

An online retailer receives daily CSV exports (orders, items, payments, customers, products, sellers, reviews).
The business wants trusted answers to questions like *"How much revenue did we make each month?"* and
*"Which product categories sell best?"* The raw files have duplicates, text-typed numbers and dates,
inconsistent city names and misspelled columns, so they cannot be used for reporting directly.

This project builds the pipeline that makes the data trustworthy and query-ready.

## Architecture

```mermaid
flowchart LR
    T[ADF trigger<br/>daily 06:00 IST] --> P[ADF pipeline<br/>pl_daily_lakehouse]
    P -->|Databricks Job activity<br/>managed identity| C
    P -. on failure .-> M[Azure Monitor alert<br/>email]
    A[Olist CSV files] -->|upload| B[(ADLS Gen2<br/>landing)]
    B --> C[Azure Databricks job<br/>Serverless notebook]
    C --> D[(bronze<br/>raw Delta)]
    D --> E[(silver<br/>clean Delta)]
    E --> F[(gold<br/>star schema + reports)]
    G[Unity Catalog<br/>external locations] -. governs access .-> B
    H[Access Connector<br/>managed identity] -. RBAC: Storage Blob Data Contributor .-> B
```

| Layer | Storage | What it holds |
|---|---|---|
| landing | `abfss://landing@<storage>.dfs.core.windows.net/` | 9 raw CSV files |
| bronze | `bronze` container, schema `dbw_retail.bronze` | CSVs as Delta tables, all columns as strings, plus `_ingested_at` and `_source_file` audit columns |
| silver | `silver` container, schema `dbw_retail.silver` | typed, trimmed, de-duplicated tables; misspelled columns fixed |
| gold | `gold` container, schema `dbw_retail.gold` | `fact_order_items`, `dim_customer`, `dim_product`, `dim_seller`, `dim_date`, `monthly_sales`, `category_sales` |

## Tech stack

Azure Data Lake Storage Gen2 · Azure Databricks (Serverless, Jobs) · Azure Data Factory · Azure Monitor · PySpark · Delta Lake · Unity Catalog
(storage credential, external locations, managed locations) · Access Connector for Azure Databricks
(managed identity) · Azure RBAC

## Key design decisions

- **No secrets in code.** Databricks reaches the data lake through a Unity Catalog storage credential backed by a
  managed identity (Access Connector) with the *Storage Blob Data Contributor* role. There are no account keys or
  SAS tokens anywhere in the repo.
- **One schema per layer, one container per layer.** Each schema's `MANAGED LOCATION` points at its own container,
  so storage and permissions stay separated by layer.
- **Idempotent runs.** Every table is written with `mode("overwrite")`, so the pipeline can be re-run safely.
- **Bronze keeps raw strings.** Typing and cleaning happen only in silver, so bad source data never breaks ingestion
  and bronze is always a faithful copy of what arrived.
- **Star schema at item grain.** `fact_order_items` has one row per `order_id + order_item_id`, joined to
  customer, product, seller and date dimensions.
- **Fail loudly on bad data.** The run stops if any data quality check fails.
- **ADF orchestrates, Databricks transforms.** ADF runs a Databricks *job* by its ID instead of pointing at a notebook,
  so compute and code settings stay in Databricks and the ADF pipeline stays small.
- **Passwordless orchestration.** ADF signs in to Databricks with its managed identity, which has the Contributor role
  on the workspace and is also added inside Databricks as a service principal.
- **Failures are visible.** The ADF activity retries once after 2 minutes; if the run still fails, an Azure Monitor
  alert emails the owner.

## Data quality checks

| Check | Result |
|---|---|
| Every bronze table has rows | PASS |
| Fact grain is unique (`order_id + order_item_id`) | PASS |
| No negative prices | PASS |
| Every fact row has a customer in `dim_customer` | PASS |
| Every fact row has a date in `dim_date` | PASS |

## Results (full Olist dataset)

| Table | Rows |
|---|---|
| bronze.customers | 99,441 |
| bronze.geolocation | 1,000,163 |
| bronze.order_items | 112,650 |
| silver.geolocation (one point per zip prefix) | 19,015 |
| silver.order_reviews | 99,224 |
| gold.fact_order_items | 112,650 |
| gold.dim_customer | 99,441 |
| gold.dim_product | 32,951 |
| gold.dim_date | 774 |
| gold.monthly_sales | 23 |
| gold.category_sales | 74 |

The whole pipeline runs in about 2 minutes on Databricks Serverless compute.

## How to run it yourself

1. **Data:** download the Olist dataset from Kaggle ("Brazilian E-Commerce Public Dataset by Olist").
2. **Azure:** create a resource group, a storage account with *hierarchical namespace* enabled, and four containers:
   `landing`, `bronze`, `silver`, `gold`. Upload the 9 CSVs to `landing`.
3. **Databricks:** create an Azure Databricks workspace.
4. **Access:** create an *Access Connector for Azure Databricks*, give it the *Storage Blob Data Contributor* role on
   the storage account, then in Databricks create a storage credential with that connector and one external
   location per container.
5. **Code:** add this repo as a Databricks Git folder, open `notebooks/olist_lakehouse_pipeline.py`, set
   `STORAGE_ACCOUNT` and `CATALOG` in the first code cell, attach Serverless compute and click **Run all**.

Step-by-step notes are in [`docs/setup_notes.md`](docs/setup_notes.md).

## Orchestration (v2.0)

| Piece | Name | What it does |
|---|---|---|
| Databricks job | `olist_daily_pipeline` | Runs the notebook from this repo on Serverless compute |
| ADF linked service | `ls_databricks` | Connects ADF to Databricks with managed identity |
| ADF pipeline | `pl_daily_lakehouse` | One Databricks Job activity, 1 hour timeout, 1 retry after 120 s |
| ADF trigger | `tr_daily_6am` | Every day at 06:00 IST (kept stopped when not needed, to save cost) |
| Azure Monitor alert | `alert-pipeline-failed` | Emails when *Failed pipeline runs* > 0 |

Tested end to end: the ADF debug run succeeded in 2 min 26 s, and the Databricks job run it started succeeded in
2 min 8 s. The JSON definitions are in [`adf/`](adf) and [`databricks/`](databricks), and the setup, including the
permission problem found while testing and how it was fixed, is in
[`docs/v2_orchestration_notes.md`](docs/v2_orchestration_notes.md).

## Version history

| Version | Status | What it adds |
|---|---|---|
| **v1.0** | ✅ Released | ADLS Gen2 data lake, Databricks medallion pipeline (bronze → silver → gold), star schema, Unity Catalog access with managed identity, data quality checks |
| **v2.0** | ✅ Released | Databricks job + Azure Data Factory pipeline (managed identity), daily 6 AM schedule, retry, failure email alert |
| **v3.0** | 🚧 Planned | Incremental loads (watermark pattern) and SCD Type 2 history for customers |

Each version is tagged in Git, so the code for any version can be viewed under **Releases**.

## Dataset

Olist Brazilian E-Commerce Public Dataset (Kaggle, CC BY-NC-SA 4.0). The data files are not stored in this repo.
