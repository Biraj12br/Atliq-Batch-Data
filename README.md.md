# AtliQ Commerce — End-to-End Data Engineering Capstone

An Azure-based analytics pipeline for an online retailer. The project separates the live transactional database (OLTP) from the analytics warehouse (OLAP), so reporting does not run heavy queries against the operational application.

## Architecture

```mermaid
flowchart LR
  SQL[Azure SQL OLTP<br/>customers, products, orders,<br/>order_items, payments]
  FILES[External files<br/>supplier prices CSV, marketing spend CSV,<br/>clickstream JSON Lines]
  LAND[ADLS Gen2 landing]
  ADF[Azure Data Factory<br/>metadata-driven ingestion]
  CTRL[ETL control table<br/>watermarks]
  BR[Bronze — ADLS<br/>raw Parquet and files]
  SI[Silver — Databricks<br/>PySpark + Delta + Unity Catalog]
  DBT[dbt Core<br/>staging, models and tests]
  GOLD[Gold — external Delta tables<br/>ADLS + Unity Catalog]
  FAB[Microsoft Fabric<br/>OneLake shortcut / Power BI]
  SQL --> ADF
  FILES --> LAND --> ADF
  CTRL <--> ADF
  ADF --> BR --> SI --> DBT --> GOLD --> FAB
```

Git and GitHub Actions support version control and dbt CI; nightly orchestration, data-quality logs and failure alerts support reliability.

## Technology stack

| Layer | Technology |
|---|---|
| Operational database | Azure SQL Database |
| Storage | Azure Data Lake Storage Gen2 |
| Ingestion | Azure Data Factory |
| Transformation | Azure Databricks, PySpark, Delta Lake, Unity Catalog |
| Modeling | dbt Core with Databricks adapter |
| Reporting | Microsoft Fabric, Power BI |
| Version control and CI | Git, GitHub, GitHub Actions |

## Data flow

1. **Source:** Azure SQL holds five normalized operational tables. Supplier price history, marketing spend and website clickstream arrive as external files. A Python simulator generates new transactions and can update existing orders.
2. **Bronze:** ADF reads `etl.control_table` and uses parameterized datasets and a ForEach loop. Customers and products are full snapshots; orders and payments use `updated_at`, and order items use `created_at` for incremental ingestion. Capture the run start in UTC and advance each watermark only after a successful copy. Incremental batches land under `bronze/<table>/ingest_date=YYYY-MM-DD/`. CSVs land as text; clickstream is copied unchanged.
3. **Silver:** Databricks cleans and types data, standardizes values, flags QA accounts, logs data-quality rules and quarantines malformed web events. Full tables are overwritten; incremental tables use Delta MERGE on business keys. Orders and payments update only when newer; order items insert only. A missing-batch guard allows quiet nights to succeed.
4. **Gold:** dbt reads Silver through staging models, resolves business duplicates, excludes QA accounts and builds tested reporting tables. Gold is stored as external Delta tables at the configured ADLS path.
5. **Serve:** A Fabric Lakehouse shortcut exposes Gold to Power BI without copying data. Relationships connect the sales fact to dimensions and web sessions to the date dimension.

## Reporting model

| Gold model | Grain / purpose |
|---|---|
| `fact_sales` | One row per order item; quantity, item price, gross revenue and status |
| `dim_customer` | One row per customer, including first order date |
| `dim_product` | One row per product, including current supplier cost and unit margin |
| `dim_date` | One row per calendar day |
| `fact_web_sessions` | One row per session with funnel-stage flags |

## Dashboard

- Monthly revenue trend
- Top products and categories by revenue
- Top cities by revenue
- New versus returning customers, based on first order date (not signup date)
- Website conversion funnel: sessions → product view → add to cart → checkout → purchase

Use date and category slicers. Exclude cancelled orders from revenue and show returns separately when calculating net revenue. State the revenue definition on the dashboard.

## Setup and execution

### Prerequisites

Azure SQL, ADLS Gen2, ADF, Azure Databricks with Unity Catalog, a Fabric workspace, Python 3.10+, VS Code with the MSSQL extension, and Git. The simulator requires ODBC Driver 18 for SQL Server. Fabric trial access requires an eligible organizational account; check trial limits and costs before provisioning.

### 1. Initialize the operational database

Run the supplied SQL scripts in order:

```text
01_schema_ddl.sql
02_insert_customers.sql
03_insert_products.sql
04_insert_orders.sql
05_insert_order_items.sql
06_insert_payments.sql
07_etl_control_table.sql
```

Copy `.env.example` to `.env` next to the simulator and configure `AZ_SQL_SERVER`, `AZ_SQL_DB`, `AZ_SQL_USER` and `AZ_SQL_PASSWORD`. Never commit credentials.

```bash
pip install -r requirements.txt
python daily_order_simulator.py --orders 20
# Optional: exercise updates to existing orders
python daily_order_simulator.py --orders 20 --update-existing 5
```

### 2. Configure ingestion

Create the ADF linked services for SQL, ADLS and Databricks. Configure parameterized SQL and Parquet datasets, import the pipeline JSON, and configure the control table lookup, ForEach, load-type branches and watermark update. Place the CSVs in `landing/csv/` and JSON Lines files in `landing/clickstream/`. Copy clickstream as binary to preserve malformed lines for quarantine.

### 3. Configure and run Silver

Grant the Databricks access connector managed identity Storage Blob Data Contributor on the storage account. Configure the Unity Catalog storage credential and external location, then create the `atliq` catalog and `silver` and `gold` schemas. Set the notebook Bronze path and pass `run_date` from the orchestrator in `yyyy-MM-dd` format. Run the Silver notebooks, including the data-quality and clickstream transformations.

### 4. Build and test Gold

Configure `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN` as environment variables. The dbt profile uses the `atliq` catalog and `gold` schema for development/production builds, and a separate `ci` schema for CI.

```bash
cd atliq_gold
pip install "dbt-databricks>=1.10,<2.0"
dbt deps
dbt build
```

Configure `+location_root` for Gold external tables to point to the intended ADLS path, using `{{ target.schema }}` to isolate CI from Gold. Connect Fabric to the Gold path with a OneLake shortcut and configure the semantic model relationships.

### 5. Orchestrate and monitor

Schedule ADF → Silver notebook → dbt build as a nightly chain. Pass the same run date through the pipeline. Configure failure alerts and log run start, row counts and status. Run dbt tests as quality gates and review `atliq.silver.dq_log` after each run.


### Idempotency check

Run the nightly pipeline twice without generating new transactions between runs. Compare the following results; they should be identical:

```sql
SELECT COUNT(*) AS fact_rows, SUM(gross_revenue) AS total_gross_revenue
FROM atliq.gold.fact_sales;
```

Also test a night with no new incremental data and confirm Silver remains unchanged. Capture the successful run, checkpoint results, data-quality log and dashboard screenshots as evidence.

## Suggested repository layout

```text
sql/                    # OLTP schema, seed scripts and ETL control table
data_assets/            # source files and Python simulator
adf/                    # exported pipeline and trigger configuration
notebooks/              # Databricks Silver transformations
atliq_gold/             # dbt project, staging, gold models and tests
.github/workflows/      # dbt CI on pull requests
docs/                   # architecture, dashboard and validation evidence
```

This is a suggested layout; adjust paths to match the actual repository.

## CI and security

Run `dbt build --target ci` on pull requests using GitHub repository secrets. Keep CI storage separate from production Gold. Commit `.env.example`, not `.env`; exclude credentials, tokens, `.venv/`, `target/`, `dbt_packages/` and logs. Rotate any secret accidentally committed.


## Cost management

Set an Azure budget alert, stop unused compute and delete the project resource group when finished if its resources are no longer needed. The optional scale-up pack is separate from the core milestones.
