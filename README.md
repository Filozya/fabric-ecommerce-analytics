# End-to-End E-Commerce Analytics Platform | Microsoft Fabric

## Overview
<!-- 2–3 lines: business problem + what you built -->

## Architecture
docs/architecture.png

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
