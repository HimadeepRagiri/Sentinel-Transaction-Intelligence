# SENTINEL

### Financial Transaction Intelligence & Fraud Analytics Platform

![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-EF3E2C?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-2F6DB5)
![Snowflake](https://img.shields.io/badge/Snowflake-Cloud%20Data%20Warehouse-29B5E8?logo=snowflake&logoColor=white)
![SQL](https://img.shields.io/badge/Analytics-SQL-336791?logo=postgresql&logoColor=white)
![Dataset](https://img.shields.io/badge/Data-PaySim%20Synthetic%20Transactions-6A5ACD)

**Sentinel is a batch financial-transaction analytics platform built with Databricks, Apache Spark, PySpark, Delta Lake, Snowflake, and SQL.** It takes the PaySim mobile-money dataset through a lakehouse-style Bronze–Silver–Gold pipeline, transfers the curated transaction records into Snowflake, and exposes reusable analytical models for transaction monitoring and descriptive fraud-risk analysis.

The project is intentionally focused on **data engineering, data transformation, cloud warehousing, and financial analytics**. It is not a machine-learning fraud predictor or a real-time fraud-detection service.

---

## Contents

- [Project at a glance](#project-at-a-glance)
- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Technology and responsibilities](#technology-and-responsibilities)
- [Dataset](#dataset)
- [Databricks implementation](#databricks-implementation)
- [Snowflake implementation](#snowflake-implementation)
- [Financial and fraud analytics](#financial-and-fraud-analytics)
- [Observed results](#observed-results-from-the-captured-run)
- [Data quality and validation](#data-quality-and-validation)
- [Screenshots](#screenshots)
- [Repository structure](#repository-structure)
- [How to reproduce the project](#how-to-reproduce-the-project)
- [Design decisions and scope boundaries](#design-decisions-and-scope-boundaries)
- [Limitations and interpretation notes](#limitations-and-interpretation-notes)

## Project at a glance

| Area | Implementation |
|---|---|
| Project | Sentinel — Financial Transaction Intelligence & Fraud Analytics Platform |
| Business domain | Fintech, digital payments, transaction monitoring, and fraud-risk analytics |
| Source | PaySim synthetic mobile-money transaction dataset |
| Source file | `PS_20174392719_1491204439457_log.csv` |
| Source data size | 6,362,620 transaction rows and 11 source columns in the captured run |
| Processing platform | Databricks Free Edition |
| Processing engine | Apache Spark with PySpark |
| Lakehouse storage | Delta Lake tables registered in Unity Catalog |
| Warehouse | Snowflake |
| Transformations | PySpark DataFrames and Snowflake SQL |
| Data architecture | Bronze → Silver → Gold in Databricks; RAW → ANALYTICS → MARTS in Snowflake |
| Integration | Curated CSV export from Databricks and controlled manual upload into Snowflake |
| Analytics | Transaction KPIs, transaction-type exposure, simulation-time trends, account exposure, and data-quality diagnostics |
| Execution model | Manually initiated batch workflow; no always-on service or scheduled orchestration |

### What the project delivers

- A raw transaction layer and cleaned transaction layer stored as Delta tables.
- Four business-oriented Gold aggregate tables in Databricks.
- A Snowflake raw table, staging view, transaction fact table, and four analytical mart views.
- Eight SQL analysis queries covering transaction activity, fraud labels, account exposure, simulation time, balance movements, and data quality.
- Screenshots from the completed Databricks and Snowflake environments.

## Business problem

A digital-payments business processes a large number of money movements. Its finance and risk teams need a consistent analytical foundation to answer questions such as:

1. How many transactions are processed, and what is their aggregate value?
2. How does activity differ across `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, and `TRANSFER`?
3. What share of transactions carries the simulator's fraud label?
4. Which transaction types have the highest fraud-labelled transaction count, rate, and amount?
5. How does transaction activity and fraud exposure vary across the simulation period?
6. Which originating accounts have the highest amount associated with fraud-labelled transactions?
7. Do the recorded sender and receiver balance movements align with transaction amounts?
8. Are there invalid values, missing identifiers, or repeated records that should be investigated?

Sentinel addresses these questions by turning a large source CSV into structured, reusable tables and views that can be queried by analysts. The output is descriptive intelligence for analysis and investigation; it does not make automated decisions about live payments.

## Architecture

The implementation gives each platform a distinct responsibility:

- **Databricks** reads and processes the source data with Spark, persists Delta tables, performs quality diagnostics, and creates Gold aggregates.
- **Snowflake** receives the cleaned transaction-level export, builds a warehouse-oriented analytics model, and serves business-facing SQL views.
- **The transfer between platforms is manual and file-based.** This is a deliberate choice for this version of the project, not an automated Databricks–Snowflake connector.

### End-to-end data flow

```mermaid
flowchart LR
    A[PaySim source CSV<br/>11 original columns] --> B[Unity Catalog Volume]
    B --> C[Databricks notebook<br/>PySpark / Apache Spark]

    C --> D[BRONZE<br/>bronze_transactions<br/>Delta table]
    D --> E[SILVER<br/>silver_transactions<br/>cleaned and deduplicated]

    E --> G1[GOLD<br/>gold_overall_kpis]
    E --> G2[GOLD<br/>gold_transaction_type]
    E --> G3[GOLD<br/>gold_daily_risk]
    E --> G4[GOLD<br/>gold_account_risk]

    E --> X[Transaction-level CSV export<br/>repartitioned files]
    X --> H[Manual browser handoff]
    H --> R[Snowflake RAW<br/>TRANSACTIONS]
    R --> S[ANALYTICS<br/>STG_TRANSACTIONS view]
    S --> F[ANALYTICS<br/>FCT_TRANSACTIONS table]

    F --> M1[MARTS<br/>MART_OVERALL_KPIS]
    F --> M2[MARTS<br/>MART_TRANSACTION_TYPE]
    F --> M3[MARTS<br/>MART_DAILY_RISK]
    F --> M4[MARTS<br/>MART_ACCOUNT_RISK]
```

### Databricks medallion layers

```mermaid
flowchart TB
    subgraph Bronze[BRONZE - source preservation]
        B1[Source columns]
        B2[Ingestion timestamp]
        B3[Source file metadata]
    end
    subgraph Silver[SILVER - standardised transaction records]
        S1[Renamed and typed fields]
        S2[Simulation day and hour]
        S3[Balance movement deltas]
        S4[SHA-256 record fingerprint]
        S5[Validity filters and deduplication]
    end
    subgraph Gold[GOLD - analytical aggregates]
        G1[Overall KPIs]
        G2[Transaction-type metrics]
        G3[Daily risk trends]
        G4[Origin-account exposure]
    end
    Bronze --> Silver --> Gold
```

### Snowflake logical model

```mermaid
flowchart TB
    subgraph RAW[RAW schema]
        R1[(TRANSACTIONS<br/>11 source columns)]
    end
    subgraph ANALYTICS[ANALYTICS schema]
        A1[STG_TRANSACTIONS<br/>view]
        A2[(FCT_TRANSACTIONS<br/>table / 16 columns)]
    end
    subgraph MARTS[MARTS schema]
        M1[MART_OVERALL_KPIS]
        M2[MART_TRANSACTION_TYPE]
        M3[MART_DAILY_RISK]
        M4[MART_ACCOUNT_RISK]
    end
    R1 --> A1 --> A2
    A2 --> M1
    A2 --> M2
    A2 --> M3
    A2 --> M4
```

## Technology and responsibilities

| Technology | How it is used in Sentinel |
|---|---|
| Databricks | Managed environment for notebook-based data engineering and Delta table management |
| Apache Spark | Distributed data processing engine used to read and transform the transaction dataset |
| PySpark | DataFrame transformations, validation summaries, aggregations, and exports |
| Delta Lake | Persistent Bronze, Silver, and Gold table storage |
| Unity Catalog | Organises the volume, schema, and registered Databricks tables |
| Snowflake | Cloud data warehouse for the raw load, analytical fact table, and business-facing views |
| Snowflake SQL | Data modelling, deduplication, aggregation, window functions, and analytical diagnostics |
| GitHub | Version-controlled source code, SQL scripts, project documentation, and evidence screenshots |

## Dataset

Sentinel uses **[Synthetic Financial Datasets for Fraud Detection (PaySim)](https://www.kaggle.com/datasets/ealaxi/paysim1)**, a synthetic mobile-money transaction dataset generated using the PaySim simulator.

The dataset used by the notebook is expected to be named:

```text
PS_20174392719_1491204439457_log.csv
```

The captured source-read output reports **6,362,620 rows**. The source has 11 fields:

| Source field | Meaning in this project |
|---|---|
| `step` | Simulation step; treated as an hour index, not a calendar timestamp |
| `type` | Transaction type: `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, or `TRANSFER` |
| `amount` | Transaction amount in the dataset's units |
| `nameOrig` | Originating account identifier |
| `oldbalanceOrg` | Origin account balance before the transaction |
| `newbalanceOrig` | Origin account balance after the transaction |
| `nameDest` | Destination account identifier |
| `oldbalanceDest` | Destination account balance before the transaction |
| `newbalanceDest` | Destination account balance after the transaction |
| `isFraud` | Simulator-provided fraud label |
| `isFlaggedFraud` | Separate simulator-provided flag indicator |

**The source CSV is not committed to this repository.** Download it from Kaggle and upload it to the Databricks Volume when reproducing the workflow. This keeps the repository lightweight and avoids redistributing the dataset.

## Databricks implementation

The implementation is contained in [`databricks/01_sentinel_pyspark.py`](databricks/01_sentinel_pyspark.py). Import this Python file into a Databricks workspace as a notebook and run it using the workspace's managed Spark environment.

### 1. Source ingestion and schema enforcement

The notebook reads the CSV from a Unity Catalog Volume using `spark.read`, enables the header, uses permissive CSV parsing, and applies an explicit PySpark `StructType` schema for all 11 source fields. It prints the source row count, displays the inferred DataFrame schema, and previews sample records.

### 2. Bronze — raw source preservation

The notebook adds two ingestion metadata fields:

- `_ingested_at` — ingestion timestamp generated during the notebook run.
- `_source_file` — source path recorded by Spark.

It writes the result as a managed Delta table:

```text
<catalog>.sentinel.bronze_transactions
```

The original source field names are retained in this layer. The table is written in overwrite mode so a full notebook rerun rebuilds the batch output rather than appending another copy.

### 3. Silver — cleaned and standardised transactions

The Silver transformation creates consistent analytical column names and types. It includes:

- Standardisation of transaction type and account identifiers.
- Decimal conversion for monetary values.
- Integer and long types for fraud indicators and simulation steps.
- Derived `simulation_day` and `simulation_hour` values from `step`.
- Origin and destination balance movement calculations.
- A SHA-256 record fingerprint built from the source transaction attributes.
- Filters for a non-null simulation step, a non-null and non-negative amount, and one of the five recognised transaction types.
- Exact-row deduplication using the fingerprint.

The result is persisted as:

```text
<catalog>.sentinel.silver_transactions
```

The key derived fields are:

| Derived field | Calculation / interpretation |
|---|---|
| `simulation_day` | `FLOOR((step - 1) / 24) + 1` |
| `simulation_hour` | `PMOD(step - 1, 24)`, producing hour values from 0 to 23 |
| `origin_balance_delta` | Origin balance before minus origin balance after |
| `destination_balance_delta` | Destination balance after minus destination balance before |
| `_record_fingerprint` | SHA-256 hash of the source transaction attributes used for exact-row deduplication |

### 4. Data-quality diagnostics

The notebook calculates and displays a Silver-layer quality summary that includes:

- Total Silver row count.
- Negative amount rows.
- Null or invalid fraud labels.
- Missing origin and destination account identifiers.
- Origin balance movements that increase rather than decrease.

These are diagnostic checks: the notebook displays the summary but does not implement a separate data-quality framework or fail the run automatically when a diagnostic is non-zero.

### 5. Gold — business-ready aggregates

Four Delta tables are built from the Silver transaction table:

| Gold table | Grain | Main measures |
|---|---|---|
| `gold_overall_kpis` | One overall summary row | Transaction count, total and average amount, fraud-labelled transaction count, fraud-associated amount, simulator flag count, and fraud rate |
| `gold_transaction_type` | One row per transaction type | Transaction count, total and average amount, fraud count, fraud-associated amount, and fraud rate |
| `gold_daily_risk` | One row per simulation day | Daily volume, total amount, fraud count, fraud-associated amount, and fraud rate |
| `gold_account_risk` | One row per originating account | Transactions, amount sent, fraud count, fraud-associated amount, and fraud rate |

The notebook also runs a Spark SQL example against the transaction-type aggregate and displays samples of the Gold tables.

### 6. Export for Snowflake

The notebook writes the four Gold aggregates as compact CSV exports under the Volume's `exports` directory. It separately exports the Silver transaction-level records for Snowflake, restoring the 11 source-style column names expected by the Snowflake raw table.

The transaction-level export uses `repartition(8)` and `maxRecordsPerFile = 1,000,000`. This creates manageable CSV part files for the manual transfer. Upload the generated `part-*.csv` data files; do not upload Spark's `_SUCCESS` marker or other metadata files.

## Snowflake implementation

The Snowflake implementation is split into three ordered SQL scripts under [`snowflake/sql/`](snowflake/sql/):

1. [`01_setup.sql`](snowflake/sql/01_setup.sql)
2. [`02_transform.sql`](snowflake/sql/02_transform.sql)
3. [`03_analysis.sql`](snowflake/sql/03_analysis.sql)

### 1. Warehouse and raw layer — `01_setup.sql`

The setup script creates:

- `SENTINEL_WH`, configured in the script as an X-Small warehouse with auto-suspend after 60 seconds, auto-resume enabled, and initially suspended.
- Database `SENTINEL_DB`.
- Project schemas `RAW`, `ANALYTICS`, and `MARTS`.
- CSV file format `RAW.PAYSIM_CSV_FORMAT`.
- Raw table `RAW.TRANSACTIONS` with the 11 PaySim source columns.

The raw table deliberately retains the source naming convention. The Databricks transaction-level CSV files are loaded into this table through the Snowsight data-loading interface.

> **Important for reruns:** `01_setup.sql` uses `CREATE OR REPLACE TABLE RAW.TRANSACTIONS`. Running the setup script again after loading data replaces the raw table and removes its loaded rows. Run setup before the initial load, or rerun it only when you intentionally want to reset the raw table.

### 2. Staging and fact model — `02_transform.sql`

The transformation script first creates `ANALYTICS.STG_TRANSACTIONS`, a view that:

- Standardises the source field names.
- Casts numeric fields to the intended warehouse types.
- Derives simulation day and simulation hour.
- Calculates origin and destination balance deltas.
- Retains the simulator fraud and flag indicators.
- Filters rows with a missing step, missing or negative amount, or an unrecognised transaction type.

It then creates `ANALYTICS.FCT_TRANSACTIONS`, a physical table derived from the staging view. A SHA-256 fingerprint is calculated from the standardised transaction attributes, and `ROW_NUMBER()` is used to retain one row per fingerprint.

The captured Snowflake object overview shows this fact table with **16 columns** and **6,362,620 rows**.

### 3. Business marts

The same script creates four views in the `MARTS` schema:

| View | Purpose |
|---|---|
| `MART_OVERALL_KPIS` | Executive-level transaction and fraud-labelled activity metrics |
| `MART_TRANSACTION_TYPE` | Transaction-type volumes, values, fraud counts, fraud-associated amounts, and rates |
| `MART_DAILY_RISK` | Transaction and fraud-labelled activity by simulation day |
| `MART_ACCOUNT_RISK` | Origin-account transaction totals and fraud-labelled exposure |

The `MART_OVERALL_KPIS` view also calculates `FLAG_COVERAGE_PCT` as the simulator flag count divided by the fraud-label count, multiplied by 100. This is the formula implemented in the SQL; it should be interpreted as a comparison of the two simulator indicators, not as a validated production detection metric.

### Snowflake object hierarchy

```text
SENTINEL_DB
│
├── RAW
│   ├── TRANSACTIONS                 (table)
│   └── PAYSIM_CSV_FORMAT            (file format)
│
├── ANALYTICS
│   ├── STG_TRANSACTIONS             (view)
│   └── FCT_TRANSACTIONS             (table)
│
└── MARTS
    ├── MART_OVERALL_KPIS            (view)
    ├── MART_TRANSACTION_TYPE        (view)
    ├── MART_DAILY_RISK              (view)
    └── MART_ACCOUNT_RISK            (view)
```

Snowflake also displays its standard `PUBLIC` and `INFORMATION_SCHEMA` schemas. The hierarchy above lists the three project schemas and the objects created by the Sentinel SQL scripts.

## Financial and fraud analytics

The file [`snowflake/sql/03_analysis.sql`](snowflake/sql/03_analysis.sql) contains eight query sections. They are intended to be run and interpreted as separate analytical questions.

| # | Analysis | Main SQL concepts | Business question |
|---:|---|---|---|
| 1 | Executive KPI overview | Aggregation, analytical view | What is the overall scale and fraud-labelled exposure of the transaction dataset? |
| 2 | Transaction-type comparison | `GROUP BY`, sums, rates, sorting | Which payment types have the greatest fraud-associated amount and rate? |
| 3 | Simulation-day trend | Time grouping, aggregation, ordering | How do transaction volume and fraud-labelled activity vary by simulation day? |
| 4 | Top originating accounts | Filtering, sorting, `LIMIT` | Which sender accounts have the highest fraud-associated amount? |
| 5 | Transaction-type ranking | `DENSE_RANK()` window function | How do transaction types rank by fraud-associated amount? |
| 6 | Simulation-hour analysis | Grouping, conditional rate calculation | At which simulation hours is fraud-labelled activity concentrated? |
| 7 | Balance reconciliation diagnostics | Conditional aggregation and numeric tolerance | How often do recorded balance movements differ from the transaction amount? |
| 8 | Data-quality summary | `COUNT_IF`, null checks, distinct counts | Are there nulls, negative amounts, invalid labels, missing accounts, or repeated fingerprints? |

The analysis uses SQL aggregations, conditional expressions, casts, null-safe division, SHA-256 hashing, and window functions. It does not train a predictive model or assign a real-time risk score to incoming payments.

## Observed results from the captured run

The values below are transcribed from the screenshots included in this repository. They document the captured run; they are not hard-coded into the pipeline.

### Row-count evidence

| Evidence point | Captured result | Screenshot |
|---|---:|---|
| Databricks source read | 6,362,620 rows | `assets/databricks/notebook_execution.png` |
| Snowflake `RAW.TRANSACTIONS` count verification | 6,362,620 rows | `assets/snowflake/data_loading.png` |
| Snowflake `ANALYTICS.FCT_TRANSACTIONS` object overview | 6,362,620 rows; 16 columns | `assets/snowflake/analytical_tables.png` |

The captured source-read, raw-table, and fact-table counts agree. The repository does not contain a separately exported Silver row-count report, so no independent Silver count is stated here.

### Transaction-type results visible in Snowflake

| Transaction type | Transactions | Fraud-labelled transactions | Fraud-associated amount | Fraud rate shown |
|---|---:|---:|---:|---:|
| `TRANSFER` | 532,909 | 4,097 | 6,067,213,184.01 | 0.7688% |
| `CASH_OUT` | 2,237,500 | 4,116 | 5,989,202,243.83 | 0.1840% |
| `CASH_IN` | 1,399,284 | 0 | 0.00 | 0.0000% |
| `PAYMENT` | 2,151,495 | 0 | 0.00 | 0.0000% |
| `DEBIT` | 41,432 | 0 | 0.00 | 0.0000% |

**Interpretation of the captured result:** `CASH_OUT` has the largest transaction volume and the slightly higher fraud-labelled transaction count (4,116). `TRANSFER`, however, has the higher fraud rate (0.7688% versus 0.1840%) and the slightly higher fraud-associated amount. The two types together account for 8,213 fraud-labelled transactions and 12,056,415,427.84 in dataset amount units. Relative to the captured total row count, that is approximately 0.1291% of transactions.

These observations show why transaction count, fraud rate, and fraud-associated amount should be examined together: the transaction type with the most fraud-labelled rows is not necessarily the type with the highest rate.

> **Interpretation boundary:** `FRAUD_AMOUNT` is calculated by summing `AMOUNT` where PaySim's `isFraud` label equals 1. It is an amount associated with simulator-labelled rows, not verified financial loss, customer loss, money recovered, or a measured business loss.

## Data quality and validation

Sentinel performs validation at both platform layers.

### Databricks checks

- Explicit source schema is applied during CSV ingestion.
- Invalid core rows are filtered from Silver using the configured step, amount, and transaction-type rules.
- Exact duplicate source records are removed using a SHA-256 fingerprint.
- Null fraud labels, invalid fraud labels, missing account identifiers, negative amounts, and selected balance movement conditions are counted in a displayed quality summary.

### Snowflake checks

- The raw-load row count is checked with `COUNT(*)`.
- The fact-table object overview provides a captured row count and column count.
- The analysis script includes balance-delta mismatch diagnostics by transaction type.
- The final query checks null/negative amounts, invalid or null fraud labels, missing account identifiers, and distinct record fingerprints.

The screenshots provide evidence for the source read, raw row-count verification, fact-table object, warehouse activity, and transaction-type analysis result. They do not show a captured output for every one of the eight analytical queries; those query definitions are included in the SQL source file.

## Screenshots

The screenshots below are stored in the repository and show the Databricks and Snowflake environments used for the captured implementation.

### Databricks

**Notebook and source ingestion** — the notebook configuration and source read, including the displayed source row count.

![Databricks notebook execution and source read](assets/databricks/notebook_execution.png)

**Bronze table** — the Bronze Delta table registered in the Databricks catalog.

![Databricks Bronze transactions table](assets/databricks/bronze_tables.png)

**Silver table** — the cleaned transaction table and its standardised columns.

![Databricks Silver transactions table](assets/databricks/silver_tables.png)

**Gold tables** — the four business aggregate tables registered alongside Bronze and Silver.

![Databricks Gold analytics tables](assets/databricks/gold_tables.png)

### Snowflake

**Warehouse** — the `SENTINEL_WH` warehouse details and query-history view.

![Snowflake SENTINEL_WH warehouse](assets/snowflake/warehouse.png)

**Database and schemas** — the `SENTINEL_DB` database with the `RAW`, `ANALYTICS`, and `MARTS` project schemas.

![Snowflake database and schemas](assets/snowflake/database_schemas.png)

**Raw-load verification** — the `COUNT(*)` result for `SENTINEL_DB.RAW.TRANSACTIONS`.

![Snowflake raw transactions row-count verification](assets/snowflake/data_loading.png)

**Fact table** — the `FCT_TRANSACTIONS` object overview, including its row and column counts.

![Snowflake FCT_TRANSACTIONS table overview](assets/snowflake/analytical_tables.png)

**Analytical SQL result** — the transaction-type comparison query and its five result rows.

![Snowflake transaction type analysis results](assets/snowflake/sql_results.png)

## Repository structure

```text
Sentinel-Transaction-Intelligence/
│
├── README.md
│
├── databricks/
│   └── 01_sentinel_pyspark.py
│
├── snowflake/
│   └── sql/
│       ├── 01_setup.sql
│       ├── 02_transform.sql
│       └── 03_analysis.sql
│
└── assets/
    ├── databricks/
    │   ├── notebook_execution.png
    │   ├── bronze_tables.png
    │   ├── silver_tables.png
    │   └── gold_tables.png
    │
    └── snowflake/
        ├── warehouse.png
        ├── database_schemas.png
        ├── data_loading.png
        ├── analytical_tables.png
        └── sql_results.png
```

The repository contains the executable notebook source, Snowflake SQL, documentation in this README, and nine evidence screenshots. The PaySim source CSV and cloud credentials are intentionally excluded.

## How to reproduce the project

The workflow is cloud-based. The notebook is executed in Databricks and the warehouse scripts are executed in Snowflake; a local Spark installation is not part of this project.

### Prerequisites

- A Kaggle account to download the [PaySim dataset](https://www.kaggle.com/datasets/ealaxi/paysim1).
- A Databricks workspace with access to notebooks, Unity Catalog Volumes, and Spark compute.
- A Snowflake account with permission to create a warehouse, database, schemas, tables, and views.
- The files in this repository.

### Step 1 — Prepare the dataset

1. Download the PaySim dataset from Kaggle and extract the archive.
2. Locate `PS_20174392719_1491204439457_log.csv`.
3. Do not rename the source columns.
4. Do not commit the CSV or any account credentials to GitHub.

### Step 2 — Set up Databricks

1. Create or open a Databricks workspace.
2. In Unity Catalog, create or choose a catalog and the `default` schema.
3. Create a Volume named `sentinel_data` under that schema.
4. Upload the PaySim CSV into the Volume.
5. Open `databricks/01_sentinel_pyspark.py` and import it into the workspace as a Python notebook.
6. Check the configuration at the top of the notebook:

   ```python
   INPUT_PATH = "/Volumes/main/default/sentinel_data/PS_20174392719_1491204439457_log.csv"
   CATALOG = "main"
   SCHEMA = "sentinel"
   ```

7. Change `INPUT_PATH` and `CATALOG` to the actual Volume path and catalog name in your workspace. Keep the schema name `sentinel` unless you intentionally change the table namespace as well.
8. Run all notebook cells. The notebook creates the Bronze, Silver, and Gold Delta tables and writes the exports under the Volume's `exports` directory.
9. Verify the six tables in the `sentinel` schema and inspect the notebook's quality summary and Gold outputs.

**Workspace-specific naming note:** the committed notebook defaults to the `main` catalog and `/Volumes/main/default/sentinel_data/...` path. The captured Databricks Catalog Explorer screenshots display the `sentinel` schema beneath a catalog labelled `workspace`. Catalog names are workspace-specific; update the notebook's `CATALOG` and `INPUT_PATH` to match the catalog and Volume that actually exist in the workspace where you run it.

### Step 3 — Export the transaction data

1. In the Volume, open `exports/snowflake_raw_parts`.
2. Download every generated `part-*.csv` data file.
3. Do not upload `_SUCCESS` or other Spark metadata files.
4. Keep all part files together for the Snowflake load.

The notebook also exports the four Gold aggregate tables as separate CSV folders. The Snowflake SQL model in this repository builds its own marts from `FCT_TRANSACTIONS`; the Snowflake upload step described here is for the Silver transaction-level export.

### Step 4 — Set up Snowflake

1. Open Snowsight and create a SQL worksheet.
2. Run `snowflake/sql/01_setup.sql` before loading the transaction data.
3. Confirm that `SENTINEL_DB` contains the `RAW`, `ANALYTICS`, and `MARTS` schemas and that `RAW.TRANSACTIONS` exists.

Remember that re-running the setup script replaces `RAW.TRANSACTIONS` with a new empty table.

### Step 5 — Load the Databricks export into Snowflake

1. Open Snowsight's data-loading interface.
2. Choose the option to load files into an existing table.
3. Select `SENTINEL_DB.RAW.TRANSACTIONS`.
4. Select all downloaded transaction `part-*.csv` files.
5. Configure CSV parsing to use the comma delimiter, skip the header row, and recognise double-quoted fields.
6. Check the preview and confirm that the 11 source columns map to the corresponding raw-table columns.
7. Load the files. Avoid appending the same files more than once.
8. Verify the load with:

   ```sql
   USE WAREHOUSE SENTINEL_WH;

   SELECT COUNT(*)
   FROM SENTINEL_DB.RAW.TRANSACTIONS;
   ```

### Step 6 — Build Snowflake analytical objects

1. Open `snowflake/sql/02_transform.sql` in a worksheet.
2. Execute the script to create `STG_TRANSACTIONS`, `FCT_TRANSACTIONS`, and the four MARTS views.
3. Inspect the objects in the Snowflake database explorer.
4. Check the fact-table row count and confirm that the table has the expected derived columns and record fingerprint.

### Step 7 — Run the analysis queries

1. Open `snowflake/sql/03_analysis.sql`.
2. Run the eight query sections individually so each result can be inspected.
3. Review the transaction-type, daily, account, hourly, balance-reconciliation, and data-quality outputs.
4. Record interpretations using the actual results from your run; do not assume that results will be identical if the input file or transformations are changed.

### Step 8 — Capture evidence and manage compute

1. Capture screenshots of the notebook execution, catalog tables, Snowflake schemas, loaded row counts, fact table, and analytical query results.
2. Store screenshots under the corresponding `assets/databricks/` and `assets/snowflake/` folders.
3. Update this README only with results that you have actually observed.
4. Suspend the Snowflake warehouse when it is not needed, and review the current provider plan and usage limits for the accounts being used.

## Design decisions and scope boundaries

Sentinel deliberately concentrates on demonstrating two data platforms and their respective strengths.

| Component | Decision | Reason |
|---|---|---|
| Databricks | Included | Primary Spark processing and lakehouse environment |
| Apache Spark / PySpark | Included | Distributed CSV ingestion, transformations, aggregation, and export |
| Delta Lake | Included | Table storage for the Bronze, Silver, and Gold layers |
| Unity Catalog | Included | Organises tables, schemas, and the input Volume |
| Snowflake | Included | Warehouse storage and SQL analytics |
| Advanced SQL | Included | Analytical modelling, aggregations, window functions, and diagnostics |
| Airflow | Excluded | Workflow is manually initiated; orchestration is outside this version's scope |
| Docker | Excluded | No local containerised runtime is required |
| dbt | Excluded | Transformations are implemented directly in Spark and Snowflake SQL |
| AWS services | Excluded | No separately configured AWS infrastructure is part of this repository |
| PostgreSQL | Excluded | Snowflake is the warehouse in this implementation |
| Machine-learning model / MLOps | Excluded | The project analyses simulator-provided labels; it does not predict fraud |
| Power BI / Tableau | Excluded | This version focuses on platform engineering and SQL analytics rather than dashboard delivery |
| API or web application | Excluded | Results are exposed through warehouse tables, views, and SQL queries |
| Automated Databricks–Snowflake connector | Excluded | The transfer uses a controlled manual CSV handoff |

The manual handoff makes the workflow easier to reproduce in restricted learning environments and keeps the two platforms' credentials separate. It is a deliberate simplification, and it should not be represented as an automated production integration.

## Limitations and interpretation notes

1. **Synthetic data:** PaySim is generated by a simulator. Its account identifiers and transaction patterns do not represent a live bank or actual customers.
2. **Descriptive, not predictive:** `isFraud` is a supplied label. Sentinel does not train a model, score new transactions, generate alerts, or block payments.
3. **Fraud-associated amount is not confirmed loss:** the amount is the sum of transaction values for rows labelled as fraud by the simulator. It is not a measure of realised or recoverable financial loss.
4. **Simulation time is not calendar time:** `step` is converted to a simulation day and hour. No real-world transaction timestamp is created.
5. **No currency assumption:** the project keeps the dataset's numeric amount units and does not attach an unsupported currency symbol or perform currency conversion.
6. **Simulator flag and fraud label differ:** `isFlaggedFraud` and `isFraud` are separate source indicators. They should not be treated as interchangeable.
7. **Fingerprint-based deduplication:** the source does not provide a unique transaction ID in the 11 fields used here. The hash identifies identical attribute combinations; two genuinely separate transactions with identical values across all hashed fields cannot be distinguished by this method.
8. **Account analysis is sender-focused:** `gold_account_risk` and `MART_ACCOUNT_RISK` group by the originating account. They do not implement destination-account or graph/network analysis.
9. **Quality checks are diagnostic:** the code displays counts and diagnostic queries; it does not provide a full data-quality test framework, alerting system, or automated remediation process.
10. **Batch rebuilds:** Databricks tables are written in overwrite mode. The workflow is not incremental, streaming, or scheduled.
11. **Temporary learning environments:** the project is not deployed as a permanently available service. Databricks and Snowflake account availability, quotas, and trial conditions depend on the providers' current plans.
12. **No BI dashboard:** the deliverables are tables, views, SQL scripts, and screenshots; no Power BI or Tableau dashboard is included in this repository.

---

## Project takeaway

Sentinel demonstrates an end-to-end analytical data workflow across a lakehouse processing platform and a cloud data warehouse: ingest source data, preserve a raw layer, standardise and validate transactions, create business aggregates, move curated data between platforms, build warehouse models, and answer finance and risk questions with SQL.

The central outcome is not a fraud-prediction model. It is a documented, reproducible example of **financial data engineering and transaction analytics using Databricks, Spark, Delta Lake, Snowflake, and SQL**.
