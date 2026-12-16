# End-to-End E-Commerce Analytics Platform | Microsoft Fabric

## Overview
<!-- 2–3 lines: business problem + what you built -->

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
Microsoft Fabric · Data Pipelines · PySpark · Delta Lake · T-SQL Warehouse ·
Eventstream · KQL / Eventhouse · Activator · Power BI (Direct Lake) · Deployment Pipelines · GitHub

## Dataset
Olist Brazilian E-Commerce (Kaggle) – ~100K orders, 9 tables + Bicycles streaming sample.

## Implementation
1. Bronze – parameterized ingestion pipeline
2. Silver – PySpark cleaning + incremental MERGE
3. Gold – star schema, RLS & dynamic data masking
4. Real-time – Eventstream → KQL → Activator
5. Orchestration & monitoring
6. Optimization – V-Order / OPTIMIZE
7. Deployment – Dev → Prod with Deployment Pipelines and deployment rules

## Results
| Metric | Before | After |
|---|---|---|
| Query time on orders | x s | y s |

## Challenges & Solutions
<!-- 3 real problems you hit and how you fixed them -->

## Screenshots
<!-- docs/screenshots/... -->
