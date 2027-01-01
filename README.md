# E-Commerce Lakehouse on Databricks

An end-to-end incremental **Medallion Architecture (Bronze → Silver → Gold)** built on **Databricks Serverless**, **Unity Catalog**, and **Delta Lake**. The pipeline ingests multi-batch e-commerce JSON files with schema drift and malformed records, models customer history using **SCD Type 2**, enforces **13 automated SQL data quality checks** as a release gate, orchestrates execution via a **5-task Databricks Lakeflow Job**, and refreshes a **Databricks AI/BI Executive Dashboard**.

---

## Architecture Overview

```mermaid
flowchart LR
    GEN["scripts/generate_batches.py<br/>(Upstream Producer: Batches 1–3)"] -. "JSON files" .-> VOL[("Unity Catalog Volume<br/>Raw Landing Zone")]

    subgraph LAKEFLOW["Databricks Lakeflow Job: ecommerce_lakehouse_medallion (Serverless)"]
        direction LR
        T1["1. bronze_ingestion<br/>Auto Loader → bronze.*"]
        T2["2. silver_transformations<br/>SCD1, SCD2, Quarantine, Schema Drift"]
        T3["3. gold_star_schema<br/>Star Schema + Point-in-Time SCD2 Join"]
        T4["4. data_quality_checks<br/>13 SQL Assertions (0 Retries)"]
        T5["5. refresh_gold_dashboard<br/>AI/BI Dashboard Refresh"]

        T1 --> T2 --> T3 --> T4 --> T5
    end

    VOL --> T1
```

*`scripts/generate_batches.py` is intentionally kept outside the Lakeflow Job to mirror a real upstream source system and preserve full pipeline idempotency when the job is re-run with no new files.*

---

## Tech Stack

| Layer | Technologies |
|---|---|
| **Platform & Compute** | Databricks Serverless Compute, Serverless SQL Warehouse |
| **Governance & Storage** | Unity Catalog (`ecommerce_lakehouse` catalog, Volumes, managed Delta tables), Delta Lake |
| **Ingestion & ETL** | PySpark, Databricks Auto Loader, Databricks SQL (`MERGE INTO`), Databricks Connect |
| **Orchestration** | Databricks Lakeflow Jobs (5-task sequential DAG) |
| **BI & Analytics** | Databricks AI/BI Dashboards (version-controlled `.lvdash.json`) |
| **Quality & CI/CD** | Automated SQL DQ Assertions, Ruff, pytest, GitHub Actions |

---

## Medallion Data Model

All tables reside under the `ecommerce_lakehouse` Unity Catalog across three schemas:

### 1. Bronze (`ecommerce_lakehouse.bronze`)
* **Runner:** `src/pipelines/01_bronze_ingestion.py`
* Incrementally ingests raw JSON batches (`products`, `customers`, `orders`) from a Unity Catalog Volume using **Auto Loader**, preserving source file metadata (`_source_file`) and handling incoming schema evolution without dropping fields.

### 2. Silver (`ecommerce_lakehouse.silver`)
* **Runner:** `src/pipelines/02_silver_transformations.py` executing modular SQL in `sql/silver/`
* **`silver.products`** (`01_merge_products.sql`): Deduplicated product catalog maintained as **SCD Type 1**.
* **`silver.customers`** (`02_merge_customers.sql`): Historical customer dimension maintained as **SCD Type 2** (`effective_from`, `effective_to`, `is_current`), capturing attribute transitions such as `loyalty_tier`, `city`, and `state`.
* **`silver.orders_quarantine`** (`03_merge_orders_quarantine.sql`): Routes invalid or malformed orders (null keys, non-positive quantities/prices, invalid statuses) into an auditable quarantine table with a deterministic SHA-256 `record_hash`, `quarantine_reason`, and `_quarantined_at`.
* **`silver.orders`** (`04_merge_orders.sql`): Clean, deduplicated order lines that safely surface schema-drift columns introduced in later batches (`promo_code`, `payment_channel`).

### 3. Gold (`ecommerce_lakehouse.gold`)
* **Runner:** `src/pipelines/03_gold_star_schema.py` executing modular SQL in `sql/gold/`
* **`gold.dim_date`** (`01_dim_date.sql`): Calendar dimension (`date_key`, `full_date`, `year`, `month_name`, `is_weekend`).
* **`gold.dim_products`** (`02_dim_products.sql`): Conformed product dimension.
* **`gold.dim_customers`** (`03_dim_customers.sql`): Historical customer dimension exposing surrogate key `customer_sk`.
* **`gold.fact_orders`** (`04_fact_orders.sql`): Order-line fact table joined via a **point-in-time SCD Type 2 join**, ensuring each order is attributed to the customer's exact `loyalty_tier` and location at checkout time rather than their latest profile.

> **Governance note:** Unity Catalog PK/FK constraints are informational (not enforced at write time). Rather than adding unenforced DDL constraints, relational and domain integrity is actively guaranteed by SQL merge logic and verified after every run by Task 4.

---

## Automated Data Quality Gate (13 Assertions)

`src/pipelines/04_data_quality_checks.py` runs **13 SQL checks** where every query returns a violation count (`0 = PASS`). Rather than stopping on the first failure, it evaluates all 13 rules, prints a `[PASS]` / `[FAIL]` summary, and raises a `RuntimeError` if any violation is non-zero—failing the Lakeflow task and preventing broken data from updating the executive dashboard.

| Category | Checks Enforced |
|---|---|
| **Silver Domain & Uniqueness (4)** | Zero null IDs or non-positive prices in `silver.products`; unique `product_id`; zero invalid quantities, prices, totals, timestamps, or statuses in `silver.orders`; unique `order_id` |
| **SCD Type 2 Integrity (2)** | Strictly **1** `is_current = TRUE` row per `customer_id` (catches both duplicate active rows and accidentally closed customers); valid `effective_from` / `effective_to` date windows |
| **Cross-Layer Reconciliation (5)** | Zero silent drops between `bronze.orders` and `silver.orders` + `silver.orders_quarantine` (verified via SHA-256 `record_hash`); exact row-count parity from Silver to Gold (`products`, `customers`, `orders`); exact `SUM(line_total)` revenue parity between `silver.orders` and `gold.fact_orders` |
| **Star-Schema Guardrails (2)** | Non-empty `gold.fact_orders` guard (prevents `0 = 0` false passes); 100% valid `customer_sk`, `product_id`, and `order_date_key` joins across all dimensions |

---

## Lakeflow Job Orchestration

The `ecommerce_lakehouse_medallion` Lakeflow Job runs end to end on Databricks Serverless:

| Step | Task Name | Type | Depends On | Retries |
|---|---|---|---|---|
| 1 | `bronze_ingestion` | Python script (`01_bronze_ingestion.py`) | — | 1 |
| 2 | `silver_transformations` | Python script (`02_silver_transformations.py`) | `bronze_ingestion` | 1 |
| 3 | `gold_star_schema` | Python script (`03_gold_star_schema.py`) | `silver_transformations` | 1 |
| 4 | `data_quality_checks` | Python script (`04_data_quality_checks.py`) | `gold_star_schema` | **0** *(fail fast)* |
| 5 | `refresh_gold_dashboard` | Dashboard (`Ecommerce Lakehouse Executive Dashboard`) | `data_quality_checks` | 1 |

---

## AI/BI Executive Dashboard

The published **Ecommerce Lakehouse Executive Dashboard** (exported in `dashboards/*.lvdash.json`) is backed by a single unified Gold dataset (`gold_sales_analytics`) joining `fact_orders`, `dim_customers`, `dim_products`, and `dim_date`. Using one dataset enables automatic cross-filtering and shared SQL warehouse caching across all widgets.

* **Interactive Filters:** Multi-select associative dropdowns for `Loyalty Tier` and `Category`.
* **KPI Counters:** `Total Revenue`, `Total Orders`, `Avg Order Value`.
* **Visualizations:**
  * `Daily Revenue Trend` (Line chart across batch dates)
  * `Revenue by Category & Loyalty Tier` (Stacked bar using historical SCD Type 2 loyalty tiers)
  * `Orders by Payment Channel` (Pie chart surfacing Batch 3 rescued schema-drift channels alongside `NOT_CAPTURED` for legacy batches)
  * `Top Products` (Summary table of units sold and revenue per product)

---

## Engineering Highlights & CI/CD

* **Dual-Environment Execution:** Every pipeline script resolves Spark automatically (`SparkSession.getActiveSession()` inside Lakeflow Serverless, falling back to `DatabricksSession` over Databricks Connect for remote development).
* **Kernel-Safe Path Resolution:** Because Databricks Serverless executes Python script tasks inside an IPython kernel where `__file__` is undefined, Silver and Gold runners resolve `PROJECT_ROOT` dynamically by traversing upward from `__file__` or `Path.cwd()` until locating `sql/`.
* **Spark-Free GitHub Actions CI:** Every push runs `ruff check` (configured in `pyproject.toml` with `EXE001`/`EXE002` ignored for Databricks Workspace FUSE mounts) and `pytest` (`tests/test_pipeline_structure.py`) to verify all SQL files exist, all SQL references in Python runners resolve to real files, and all pipeline scripts parse with valid Python syntax.

---

## Repository Structure

```text
ecommerce-lakehouse-databricks/
├── .github/
│   └── workflows/                     # GitHub Actions CI (Ruff + pytest)
├── dashboards/
│   └── *.lvdash.json                  # Exported Databricks AI/BI Dashboard
├── scripts/
│   └── generate_batches.py            # Deterministic incremental JSON batch generator
├── sql/
│   ├── silver/
│   │   ├── 00_create_silver_tables.sql
│   │   ├── 01_merge_products.sql
│   │   ├── 02_merge_customers.sql
│   │   ├── 03_merge_orders_quarantine.sql
│   │   └── 04_merge_orders.sql
│   └── gold/
│       ├── 01_dim_date.sql
│       ├── 02_dim_products.sql
│       ├── 03_dim_customers.sql
│       └── 04_fact_orders.sql
├── src/
│   └── pipelines/
│       ├── 01_bronze_ingestion.py
│       ├── 02_silver_transformations.py
│       ├── 03_gold_star_schema.py
│       └── 04_data_quality_checks.py
├── tests/
│   └── test_pipeline_structure.py     # Fast, Spark-free CI structure & syntax tests
├── pyproject.toml                     # Ruff & pytest configuration
└── README.md
```

---

## Running the Project

### 1. Generate Incremental Source Batches
Run `scripts/generate_batches.py` to land deterministic JSON batches (Batches 1–3) into your Unity Catalog landing Volume.

### 2. Run the Lakeflow Job
1. Clone this repository into your Databricks Workspace via **Git Folders** (`https://github.com/roshy1234/ecommerce-lakehouse-databricks`).
2. Import the dashboard file from `dashboards/` via **Dashboards → Import dashboard from file**, verify the Serverless SQL Warehouse connection, and **Publish** it.
3. Create a **Lakeflow Job** (`ecommerce_lakehouse_medallion`) chaining the five tasks in order on **Serverless** compute and click **Run now**.
4. Re-run the job with no new files to verify end-to-end idempotency (identical row counts across Bronze, Silver, and Gold with all 13 DQ checks passing).

### 3. Run Local CI Checks
```bash
ruff check src/ scripts/ tests/
pytest
```