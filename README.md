# End-to-End E-Commerce Analytics Platform | Microsoft Fabric

An end-to-end data engineering project built on **Microsoft Fabric**, covering batch ingestion, a Medallion Lakehouse, a T-SQL star-schema warehouse with security, real-time streaming analytics, orchestration and monitoring, a Direct Lake Power BI report, and Dev → Prod deployment.

## Overview
An online retailer needs a reliable analytics platform for ~100K orders spread across 9 raw CSV files, plus live monitoring of operational events. This project:
- ingests the raw files with **one parameterized pipeline**,
- cleans and standardizes them with **PySpark** into Delta tables, with **incremental MERGE (upsert)** support,
- models them into a **star schema** in a Fabric Warehouse secured with **row-level security** and **dynamic data masking**,
- processes a **live event stream** with Eventstream, KQL and Activator alerts,
- orchestrates the batch flow with a **master pipeline** with failure alerting,
- serves a **Direct Lake** Power BI report and promotes the solution from **Dev to Prod**.

## Architecture
```mermaid
flowchart LR
    subgraph SRC["Sources"]
        CSV["Olist CSV files (9)"]
        BIKES["Bicycles sample stream"]
    end

    subgraph BATCH["Batch - Medallion Lakehouse"]
        PL["Data Pipeline<br/>ForEach + Copy"]
        BRZ[("lh_bronze<br/>9 raw Delta tables")]
        NB["PySpark notebook<br/>clean + MERGE"]
        SLV[("lh_silver<br/>5 clean Delta tables")]
        SP["Stored procedure<br/>usp_load_fact_sales"]
        GLD[("wh_gold<br/>star schema + RLS + DDM")]
    end

    subgraph RT["Real-Time Intelligence"]
        ES["Eventstream"]
        EH[("Eventhouse<br/>KQL + materialized view")]
        DASH["Real-Time Dashboard"]
        ACT["Activator<br/>email alert"]
    end

    subgraph SERVE["Serving"]
        SM["Semantic model<br/>Direct Lake"]
        PBI["Power BI report"]
    end

    CSV --> PL --> BRZ --> NB --> SLV --> SP --> GLD --> SM --> PBI
    BIKES --> ES --> EH
    EH --> DASH
    EH --> ACT

    MASTER["pl_master<br/>orchestration + failure alert"] -.-> PL
    MASTER -.-> NB
    MASTER -.-> SP

    DEV["Ecom-dev"] -->|"Deployment pipeline + rules"| PROD["Ecom-prod"]
```

## Tech Stack
Microsoft Fabric · Data Pipelines · PySpark · Delta Lake · T-SQL Warehouse · Eventstream · KQL / Eventhouse · Activator · Power BI (Direct Lake) · Deployment Pipelines · GitHub

## Dataset
- **Olist Brazilian E-Commerce** (Kaggle): ~100K orders (2016–2018), 9 related tables: orders, order items, customers, products, payments, reviews, sellers, geolocation, category translation.
- **Bicycles** sample stream (built into Fabric Eventstream) for the real-time part.

The raw dataset is not stored in this repo. Download it from Kaggle. A small test file for the incremental load is in `sample_data/`.

## Implementation

### 1. Bronze: parameterized ingestion
- One **Data Pipeline** (`pl_ingest_bronze`) with an array parameter of table names, a **ForEach** loop and a single **Copy activity** using dynamic content (`@concat(item(), '.csv')`).
- Loads all 9 CSV files into Delta tables in `lh_bronze`, adding a new file only requires adding its name to the parameter.

### 2. Silver: cleaning and incremental load
- **PySpark** notebook (`nb_silver_transform`): deduplication on business keys, null-key filtering, type casting (timestamps, decimals, integers), string standardization, zip-code padding, English category names via join, and an `ingestion_date` audit column.
- Row counts logged before/after each table (orders 99,441 · customers 99,441 · products 32,951 · order items 112,650 · payments 103,886).
- **Incremental upsert** with Delta `MERGE` (`nb_orders_incremental`): a 10-row change file produced **5 updates + 5 inserts** (99,441 → 99,446 rows), verified with `DESCRIBE HISTORY` and Delta time travel.

### 3. Gold: star schema and security
- Fabric **Warehouse** built with **CTAS** and **cross-database queries** on the Silver lakehouse.
- Dimensions: `dim_customer` (99,441), `dim_product` (32,951), `dim_date` (1,096 days, 2016–2018) with surrogate keys.
- Fact: `fact_sales` (112,650 rows, order-item grain) loaded by the stored procedure `usp_load_fact_sales`; includes revenue and delivery-days metrics.
- **Row-level security** (security policy + inline table-valued function, filtering customers by state) and **dynamic data masking** on `customer_unique_id`.

### 4. Real-time analytics
- **Eventstream** → **Eventhouse (KQL database)** ingesting live bike-station events.
- KQL: windowed aggregations (`bin`, `summarize`), latest state per station (`arg_max`), time-chart trend, and a **materialized view** per neighbourhood.
- **Real-Time Dashboard** with auto-refresh and an **Activator** rule that emails when a station has fewer than 2 bikes (fired successfully during testing).

### 5. Orchestration and monitoring
- Master pipeline `pl_master`: Bronze pipeline → Silver notebook (with a `load_date` parameter passed from the pipeline) → stored procedure.
- **On-failure path** sends an Outlook email alert; tested by forcing a notebook failure and tracing the error in the **Monitoring hub**.
- Daily schedule configured.

### 6. Optimization
- Applied Delta **OPTIMIZE with V-Order** to `lh_silver.orders` and measured before/after.

### 7. Serving and deployment
- **Direct Lake** semantic model on the Gold warehouse (star-schema relationships, DAX measures: Total Revenue, Total Orders, Avg Delivery Days).
- Power BI report: KPIs, revenue trend, top 10 categories, revenue by state.
- **Deployment pipeline** promoting items from `Ecom-dev` to `Ecom-prod`, with a **deployment rule** that repoints the notebook's default lakehouse to the Prod lakehouse.

## Results

| Metric | Value |
|---|---|
| Raw tables ingested by one pipeline | 9 |
| Fact table rows | 112,650 |
| Total revenue | R$ 15.84M |
| Average delivery time | 12.41 days |
| Incremental MERGE test | 5 updated, 5 inserted |

**Optimization (`lh_silver.orders`)**

| Metric | Before | After |
|---|---|---|
| Number of files | 8 | 8 |
| Query time (GROUP BY order_status) | 0.69 s | 0.58 s |

OPTIMIZE with V-Order was applied to `lh_silver.orders`. The file count stayed at 8, most likely because the table (~100K rows) was already made up of small, well-sized files, so there was little to compact. The small query-time change is within normal variation at this size; OPTIMIZE and V-Order deliver larger gains on bigger tables with many small files.

Note: September 2018 shows a sharp drop in the revenue trend because the dataset ends early in that month.

## Challenges & Solutions

| Challenge | Solution |
|---|---|
| Sellers CSV failed in the Copy activity with `DelimitedTextBadDataDetected` at line 1348 | Changed the escape character from backslash to double quote instead of skipping rows, so no records were lost |
| Delta `MERGE` metrics were hard to read in the history output (nested JSON) | Extracted `numTargetRowsUpdated`, `numTargetRowsInserted` and related values from `operationMetrics` into separate columns |
| `dim_date` creation failed with `Msg 24574` – `nvarchar` not supported in Fabric Warehouse | Cast `DATENAME()` output to `VARCHAR`; learned that Fabric Warehouse uses `varchar`, `datetime2` and `decimal` instead of `nvarchar`, `datetime` and `money` |
| A SQL run returned "Could not find stored procedure" | Only a selected word was executed; ran the full script with nothing highlighted |
| The streaming table had no event timestamp column | Used KQL `ingestion_time()` for time windows and trends |

## Repository Structure
```
├── docs/screenshots/   # evidence for every stage
├── fabric/             # pipeline definitions (JSON)
├── kql/                # KQL queries and materialized view
├── notebooks/          # PySpark notebooks (.ipynb)
├── sample_data/        # 10-row incremental test file
└── sql/                # Gold warehouse T-SQL (dimensions, fact procedure, security)
```

## Screenshots

| Stage | Screenshot |
|---|---|
| Parameterized Copy activity | ![](docs/screenshots/04_dynamic_copy_source.png) |
| Bronze pipeline run | ![](docs/screenshots/02_pipeline_run_succeeded.png) |
| Silver row counts | ![](docs/screenshots/05_silver_row_counts.png) |
| MERGE history | ![](docs/screenshots/07_merge_history.png) |
| RLS before / after | ![](docs/screenshots/13_rls_before.png) ![](docs/screenshots/14_rls_after.png) |
| Real-Time Dashboard | ![](docs/screenshots/21_realtime_dashboard.png) |
| Master pipeline failure alert | ![](docs/screenshots/24_pipeline_failure_alert.png) |
| Semantic model | ![](docs/screenshots/29_semantic_model.png) |
| Power BI report | ![](docs/screenshots/30_powerbi_report.png) |
| Deployment pipeline | ![](docs/screenshots/31_deployment_pipeline.png) |

All screenshots: [`docs/screenshots`](docs/screenshots)

## How to Reproduce
1. Create a Fabric workspace and the items `lh_bronze`, `lh_silver` and `wh_gold`.
2. Upload the Olist CSV files to `lh_bronze/Files/landing/olist/`.
3. Import the pipeline JSON from `fabric/` and the notebooks from `notebooks/`.
4. Run the scripts in `sql/` in order on the warehouse.
5. Create an Eventstream with the Bicycles sample into an Eventhouse and run the queries in `kql/`.
