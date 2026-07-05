# Customer Complaint Pipeline — Azure SQL → Databricks Medallion → Power BI

An end-to-end data engineering pipeline that ingests U.S. consumer complaint data from **Azure SQL Database**, refines it through a **Bronze → Silver → Gold Medallion Architecture** on **Databricks**, and serves business-ready insights through an interactive **Power BI** dashboard — fully orchestrated as an automated, incremental **Databricks Job**.

<p align="left">
  <img src="https://img.shields.io/badge/Azure%20SQL-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white" alt="Azure SQL"/>
  <img src="https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white" alt="Databricks"/>
  <img src="https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="Spark"/>
  <img src="https://img.shields.io/badge/Delta%20Lake-00ADD4?style=for-the-badge&logo=delta&logoColor=white" alt="Delta Lake"/>
  <img src="https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" alt="Power BI"/>
</p>

---

## Table of Contents

- [Architecture](#architecture)
- [Data Flow: The Medallion Layers](#data-flow-the-medallion-layers)
- [Gold Layer — Star Schema](#gold-layer--star-schema)
- [Orchestration](#orchestration)
- [Dashboard](#dashboard)
- [Engineering Highlights](#engineering-highlights)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Future Improvements](#future-improvements)

---

## Architecture

<p align="center">
  <img src="images/architecture.jpeg" width="100%" alt="Pipeline Architecture"/>
</p>

The pipeline follows the **Medallion Architecture** — a layered pattern that progressively refines raw data into trusted, analytics-ready datasets. Each layer has a single, clear responsibility:

| Layer | Name | Responsibility |
|-------|------|----------------|
| 🥉 **Bronze** | Raw | Incremental ingestion from Azure SQL, stored exactly as received |
| 🥈 **Silver** | Cleaned | Cleansing, standardization, deduplication, quarantine, enrichment |
| 🥇 **Gold** | Business-Ready | Star schema (fact + dimensions) for reporting and BI |

---

## Data Flow: The Medallion Layers

### 🥉 Bronze — Incremental Raw Ingestion

The Bronze layer is the entry point. It pulls complaint records from Azure SQL over **JDBC**, adding only lineage columns (`ingestion_timestamp`, `source_system`) — the data otherwise lands exactly as it exists in the source.

The layer is **incremental and idempotent**:

- A **watermark** (`MAX(Date_received)`) means each run pulls only records at or after the last ingested date, instead of reloading everything.
- The `>=` boundary re-checks the last day for late-arriving rows, and an idempotent `MERGE ... WHEN NOT MATCHED THEN INSERT` on `Complaint_ID` guarantees those re-checked rows are never duplicated.
- Result: re-running Bronze with no new source data inserts **zero** rows — a safe, repeatable operation.

Credentials are never hardcoded; they are pulled from a **Databricks secret scope** (`complaints_jdbc`).

### 🥈 Silver — Clean, Validate, Enrich

The Silver layer rebuilds a clean, consistent dataset deterministically from Bronze:

- **Standardization** — snake_case column names, parsed dates, normalized text casing and categories.
- **Data quality** — deduplication, plus rows with a null `Complaint_ID` are routed to a **quarantine table** rather than silently dropped.
- **Reconciliation** — an automated assertion enforces `bronze_count == silver_count + quarantine_count` on every run, so no record is ever lost without being accounted for.
- **Enrichment** — derived columns add analytical value: `has_narrative`, `narrative_length`, `is_in_progress`, `is_timely_response`, `days_to_send`, and `zip3`.

### 🥇 Gold — Star Schema for BI

The Gold layer reshapes the clean data into a **Kimball star schema** — one central fact table surrounded by conformed dimensions — implemented as **views** so it always reflects the current Silver state with zero storage duplication. This is the layer Power BI reads directly.

---

## Gold Layer — Star Schema

<p align="center">
  <img src="images/star-schema.jpeg" width="90%" alt="Gold Layer Star Schema"/>
</p>

A single fact table, `fact_complaints`, references **seven dimensions** through surrogate keys:

| Table | Grain / Purpose | Key |
|-------|-----------------|-----|
| **fact_complaints** | One row per complaint | `complaint_id` + 8 foreign keys + measures/flags |
| dim_date | Calendar attributes | `date_key` (smart `yyyyMMdd` integer) |
| dim_company | Company that received the complaint | `company_key` |
| dim_product | Product & sub-product | `product_key` |
| dim_issue | Issue & sub-issue | `issue_key` |
| dim_geography | State & ZIP-3 region | `geography_key` |
| dim_submission | Submission channel & consent | `submission_key` |
| dim_response | Company response & public response | `response_key` |

The fact table also carries degenerate flags and measures (`days_to_send`, `is_timely_response`, `is_in_progress`, `has_narrative`, `narrative_length`) plus lineage columns, so common analytical questions are answered without extra joins.

---

## Orchestration

<p align="center">
  <img src="images/databricks-job.png" width="80%" alt="Databricks Job — Bronze, Silver, Gold"/>
</p>

The full pipeline runs as a **single automated Databricks Job** with three notebook tasks chained by dependency:

```
Bronze  ──►  Silver  ──►  Gold
```

- **Fail-fast dependencies** — Silver runs only if Bronze succeeds; Gold only if Silver succeeds. Any failed data-quality assertion stops the chain before bad data propagates downstream.
- **Retry policy** — the Bronze task retries up to **2 times**, since it is the only task that reaches over the network to Azure SQL and is therefore the only one exposed to transient connectivity blips. Silver and Gold are pure in-lakehouse compute and fail deterministically, so they need no retries.
- **Serverless compute** — no cluster to manage or keep warm.
- **Idempotent by design** — because every layer is safe to re-run (Bronze merges, Silver rebuilds, Gold redefines views), the entire job can be re-run at any time with no risk of duplicate or partial data.

---

## Dashboard

The Gold star schema is consumed directly by Power BI via the **Databricks SQL connector**. The report surfaces KPIs and trends across ~250K complaints.

**Overview — volume trends, channels, resolutions, top companies**

<p align="center">
  <img src="images/dashboard-overview.png" width="100%" alt="Power BI Dashboard — Overview"/>
</p>

**Products, issues & geography**

<p align="center">
  <img src="images/dashboard-products-issues.png" width="100%" alt="Power BI Dashboard — Products & Issues"/>
</p>

Highlights include KPI cards (total & open complaints, average days to send, timely-response rate), a monthly complaint-volume trend, submission-channel breakdown, top products / issues / companies, a geographic distribution map, and a drill-down company detail table.

---

## Engineering Highlights

The decisions that make this pipeline production-minded rather than a one-off script:

- **Incremental + idempotent ingestion.** Watermark-based Bronze loads paired with a `MERGE` on the natural key mean the pipeline can run on any schedule and re-run freely without duplicating data.
- **Integer surrogate keys for fast joins.** Every dimension is keyed by a compact integer instead of its natural text value, so the fact table joins on `product_key = product_key` rather than matching long strings like a full company name across millions of rows. With eight dimensions hanging off the fact, this keeps joins fast and the fact table narrow. The keys are generated with `xxhash64()` (rather than `ROW_NUMBER()`) 
- **Smart date key.** `dim_date` uses a human-readable `yyyyMMdd` integer (`20250801`) as its key — the standard Kimball exception to the surrogate-key rule — making fact-table date filters both fast and readable.
- **Data quality as code.** Null-key records are quarantined, and a reconciliation assertion (`bronze == silver + quarantine`) runs every execution, turning silent data loss into a loud, immediate failure.
- **Separation of concerns.** Bronze is incremental and append-only; the curated Silver/Gold layers are deterministic full rebuilds. This keeps raw history cheap and immutable while guaranteeing the curated layers are always internally consistent.
- **Secrets, not secrets-in-code.** All source credentials live in a Databricks secret scope.

---

## Tech Stack

| Component | Technology |
|-----------|------------|
| Source Database | Azure SQL Database |
| Ingestion | Spark JDBC + Databricks Secret Scopes |
| Processing Engine | Apache Spark (Databricks, Serverless) |
| Transformation | Spark SQL / PySpark |
| Storage Format | Delta Lake |
| Orchestration | Databricks Jobs |
| Visualization | Microsoft Power BI |

---

## Project Structure

```
├── bronze/
│   └── bronze.ipynb        # Incremental JDBC ingestion + MERGE
├── silver/
│   └── silver.ipynb        # Clean, deduplicate, quarantine, enrich, reconcile
├── gold/
│   └── gold.ipynb          # Star schema (fact + 7 dimension views)
├── images/                 # Architecture, schema, job & dashboard screenshots
└── README.md
```

---

## Getting Started

### Prerequisites

- Databricks workspace
- Azure SQL Database with the source complaint table
- Power BI Desktop (for the dashboard)

### Setup

1. **Clone the repository**
   ```bash
   git clone https://github.com/nhahub/NHA-4-073.git
   ```

2. **Create a secret scope** for the Azure SQL credentials:
   ```bash
   databricks secrets create-scope complaints_jdbc
   databricks secrets put-secret complaints_jdbc sql_user
   databricks secrets put-secret complaints_jdbc sql_password
   ```

3. **Import the notebooks** (`bronze`, `silver`, `gold`) into your Databricks workspace.

4. **Create a Databricks Job** with three notebook tasks chained in order, and set the Bronze task to retry twice:
   ```
   Bronze  ──►  Silver  ──►  Gold
   ```

5. **Connect Power BI** to the Gold views using the Databricks SQL connector. For durable scheduled refreshes, authenticate with a **Databricks Personal Access Token** ("Key" auth) so the connection survives across runs.

---



*Built as an end-to-end demonstration of modern data engineering practice: incremental ingestion, layered refinement, dimensional modeling, orchestration, and BI delivery.*