# HK Institutional Wealth Lakehouse & AI Governance Platform (`hk-wealth-lakehouse-dab`)

An end-to-end, production-patterned **Databricks Lakehouse reference architecture** designed for Hong Kong financial services. Built using **Databricks Asset Bundles (DABs)**, **Lakeflow Declarative Pipelines (DLT)**, **Unity Catalog**, **Liquid Clustering**, and **Databricks Apps**.

---

## Business Problem & Architectural Context

Institutional wealth managers and securities brokerages in Hong Kong face four recurring bottlenecks when scaling modern data and analytics platforms:

1. **Fragmented Ingestion & Schema Drift:** High-frequency HKEX trade executions (JSON) and core CRM client updates (CSV) arrive asynchronously across disparate feeds, causing brittle batch jobs to break whenever upstream schemas evolve.
2. **Strict PII & Regulatory Scrutiny (HKMA / PDPO):** Client records contain sensitive personally identifiable information—such as Hong Kong Identity Card numbers (HKID) and risk-tier changes—requiring auditable point-in-time history (SCD Type 2) and dynamic access controls without duplicating datasets for different teams.
3. **Runaway Cloud Compute & Small-File Degradation:** Legacy Hive-style partitioning (`PARTITIONED BY`) on low-cardinality dimensions (e.g., Hong Kong districts) creates severe small-file overhead, while always-on interactive clusters inflate cloud bills.
4. **Fragile "Click-Ops" Deployments:** Manually promoting notebooks across Dev, UAT, and Production introduces configuration drift, lacks automated data quality gates, and forces business advisors to wait days for static reports instead of self-serving governed insights.

---

## The Solution

**`hk-wealth-lakehouse-dab`** solves these challenges with an end-to-end, Infrastructure-as-Code **Medallion Lakehouse & Data Application blueprint** built natively on **Databricks Serverless, Lakeflow Declarative Pipelines, Unity Catalog, and Databricks Apps**:

* **Resilient Incremental Ingestion (Bronze):** Uses **Auto Loader (`cloudFiles`)** to incrementally ingest raw HKEX trade JSONs and client CSVs from Unity Catalog Volumes with automatic schema evolution and checkpointed state tracking.
* **Automated Quality Gates & Auditability (Silver):** Leverages **Lakeflow Declarative Pipelines (DLT)** to enforce declarative data quality contracts (`@dlt.expect_or_drop`)—automatically quarantining malformed trades (such as negative quantities) before they pollute downstream metrics—while maintaining full historical auditability of client risk profiles via **SCD Type 2 (`APPLY CHANGES INTO`)**.
* **Zero-Copy Governance & Dynamic PII Masking (Unity Catalog):** Secures sensitive client attributes in place using a **Unity Catalog Column-Masking UDF** on `hkid_number` (rendering `A12****(3)` for general analysts while unmasking for compliance officers), backed by automated column-level lineage and HKMA governance tags.
* **Self-Tuning Storage & FinOps Efficiency (Gold):** Replaces rigid partitioning with **Liquid Clustering (`CLUSTER BY (trade_date, ticker)`)** on Gold star-schema aggregations and executes exclusively on **Serverless Compute**—eliminating idle cluster spend and manual `Z-ORDER` maintenance.
* **Governed Self-Service Serving & CI/CD:** Exposes curated Gold KPIs and masked Silver compliance views through an interactive **Databricks App (Streamlit)** and **AI/BI SQL Dashboard**, with the entire stack packaged as code via **Databricks Asset Bundles (`databricks.yml`)** and validated automatically via **GitHub Actions**.

---

## System Architecture

```mermaid
flowchart LR
    subgraph Sources["1. Landing (Unity Catalog Volume)"]
        V1["HKEX Trade Feeds (JSON)"]
        V2["Client Master & HKID PII (CSV)"]
    end

    subgraph Bronze["2. Bronze Layer (Auto Loader)"]
        B1["bronze.raw_trades\n(Schema Evolution)"]
        B2["bronze.raw_clients\n(Incremental Stream)"]
    end

    subgraph Silver["3. Silver Layer (Lakeflow DLT + UC)"]
        S1["silver.fact_trades_cleansed\n(@dlt.expect_or_drop Quality Gates)"]
        S2["silver.dim_clients_scd2\n(SCD Type 2 + HKID Column Masking)"]
    end

    subgraph Gold["4. Gold Layer (Liquid Clustered)"]
        G1["gold.kpi_wealth_summary\n(CLUSTER BY trade_date, ticker)"]
    end

    subgraph Serving["5. Consumption & Governance"]
        D1["Databricks AI/BI SQL Dashboard"]
        A1["Databricks App (Streamlit Portal)"]
        UC["Unity Catalog Lineage & Audit"]
    end

    V1 -->|cloudFiles| B1
    V2 -->|cloudFiles| B2
    B1 -->|Stream + Quality Rules| S1
    B2 -->|APPLY CHANGES INTO| S2
    S1 & S2 -->|Star Schema Aggregation| G1
    G1 --> D1
    G1 & S2 --> A1
    Bronze & Silver & Gold -.-> UC
```

---

## Enterprise Design Decisions (Architect's Notes)

1. **Storage & Query Optimization (Liquid Clustering vs. Partitioning):**
   - Replaced legacy static `PARTITIONED BY` and manual `OPTIMIZE ZORDER BY` maintenance with **Liquid Clustering (`CLUSTER BY (trade_date, ticker)`)** on Gold tables—eliminating small-file skew on low-cardinality HK districts while enabling incremental data skipping.
2. **FinOps & Compute Cost Control:**
   - Standardized on **Serverless Compute** for Lakeflow pipelines and **2X-Small Serverless SQL Warehouses** with aggressive auto-suspend for BI/App serving—eliminating idle All-Purpose cluster burn.
3. **Regulatory Governance (HKMA / PDPO Alignment):**
   - Enforced **Unity Catalog Column-Level Masking UDFs** on `hkid_number` so analysts and advisors see masked identifiers (`A12****(3)`) by default, alongside automated column-level lineage and `@dlt.expect_or_drop` data quality contracts.
4. **CI/CD & Production Discipline:**
   - Zero manual notebook clicking in production: all pipelines, jobs, SQL tasks, and Databricks Apps are declared as Infrastructure-as-Code in `databricks.yml` and validated via **GitHub Actions** on every pull request.

---

## Repository Structure

```text
hk-wealth-lakehouse-dab/
├── README.md                          # Architecture diagram, governance & deployment guide
├── databricks.yml                     # Databricks Asset Bundle (DAB) config
├── .github/
│   └── workflows/
│       └── deploy_dab.yml             # CI/CD pipeline (validate + deploy)
├── scripts/
│   └── generate_hk_wealth_data.py     # Generates synthetic HKEX trades & client PII
├── src/
│   └── pipelines/
│       └── wealth_medallion_dlt.py    # Bronze -> Silver -> Gold Lakeflow DLT pipeline
├── sql/
│   └── unity_catalog_governance.sql   # Table comments, Column Masking & Row Filters
└── app/
    ├── app.yaml                       # Databricks App runtime config
    ├── requirements.txt               # streamlit, databricks-sql-connector, pandas
    └── app.py                         # Interactive Wealth & Governance Streamlit App
```

---

## How to Run & Deploy

### Prerequisites
* A **Databricks Workspace** (tested on **Databricks Free Edition** with Serverless Compute & Unity Catalog enabled).
* **Databricks CLI** (`v0.220+`) installed locally:
  * **macOS (Homebrew):**
    ```bash
    brew tap databricks/tap
    brew trust databricks/tap
    brew install databricks
    ```
  * **Windows (winget):**
    ```powershell
    winget install Databricks.DatabricksCLI
    ```
* A **Serverless SQL Warehouse ID** from your workspace (**SQL Warehouses** $\rightarrow$ select default Serverless warehouse $\rightarrow$ copy the Warehouse ID).


### Step 1: Bootstrap Unity Catalog Schemas & Landing Volume
In your Databricks Workspace (**Catalog Explorer**), create the catalog `hk_wealth_prod` (or use your workspace default catalog) along with four schemas and a managed landing volume:

```sql
CREATE CATALOG IF NOT EXISTS hk_wealth_prod;
CREATE SCHEMA IF NOT EXISTS hk_wealth_prod.landing;
CREATE SCHEMA IF NOT EXISTS hk_wealth_prod.bronze;
CREATE SCHEMA IF NOT EXISTS hk_wealth_prod.silver;
CREATE SCHEMA IF NOT EXISTS hk_wealth_prod.gold;
CREATE VOLUME IF NOT EXISTS hk_wealth_prod.landing.raw_feeds;
```

### Step 2: Configure Local CLI Authentication
Generate a Personal Access Token (**User Settings** $\rightarrow$ **Developer** $\rightarrow$ **Access Tokens**) and authenticate your local CLI:

```bash
databricks configure
# Enter your Workspace Host: https://<your-workspace>.cloud.databricks.com
# Enter your Personal Access Token: dapi...
```

### Step 3: Configure Warehouse ID, Validate & Deploy the Asset Bundle
Update your **Serverless SQL Warehouse ID** in two places before deploying:
1. databricks.yml (variables.warehouse_id.default)
2. app/app.yml (env → DATABRICKS_WAREHOUSE_ID)
   
Then validate and deploy the entire stack:

```bash
# 1. Validate bundle YAML syntax and resource definitions
databricks bundle validate --target dev

# 2. Deploy Lakeflow DLT pipeline, orchestration job, and Databricks App
databricks bundle deploy --target dev
```

### Step 4: Execute the End-to-End Orchestration Job & Grant App Permissions

1. Run the orchestrated workflow (`Generate Landing Feeds` -> `Lakeflow Medallion Pipeline` -> `Apply Unity Catalog PII Masking`):

   ```bash
   databricks bundle run hk_wealth_daily_orchestration --target dev
   ```

2. Grant Unity Catalog privileges to your Databricks App's Service Principal:
   * In Databricks Workspace, go to **Compute** -> **Apps** -> click `hk-wealth-advisor-app`.
   * Copy the Service Principal name (e.g., `app-xxxx hk-wealth-advisor-app`).
   * Run the following SQL in the Databricks SQL Editor (replacing `<APP_SERVICE_PRINCIPAL>` with your copied principal):

   ```sql
   GRANT USE CATALOG ON CATALOG hk_wealth_prod TO `<APP_SERVICE_PRINCIPAL>`;
   GRANT USE SCHEMA ON SCHEMA hk_wealth_prod.gold TO `<APP_SERVICE_PRINCIPAL>`;
   GRANT USE SCHEMA ON SCHEMA hk_wealth_prod.silver TO `<APP_SERVICE_PRINCIPAL>`;
   GRANT SELECT ON TABLE hk_wealth_prod.gold.kpi_wealth_summary TO `<APP_SERVICE_PRINCIPAL>`;
   GRANT SELECT ON TABLE hk_wealth_prod.silver.dim_clients_scd2 TO `<APP_SERVICE_PRINCIPAL>`;
   GRANT EXECUTE ON FUNCTION hk_wealth_prod.silver.mask_hkid TO `<APP_SERVICE_PRINCIPAL>`;
   ```

3. Start the Streamlit Wealth & Compliance Portal app:

   ```bash
   databricks bundle run hk_wealth_advisor_app --target dev
   ```


### Step 5: Enable GitHub Actions CI/CD (Optional)
Add two repository secrets in GitHub (**Settings** $\rightarrow$ **Secrets and variables** $\rightarrow$ **Actions**):
* `DATABRICKS_HOST`: Your workspace URL (`https://<your-workspace>.cloud.databricks.com`)
* `DATABRICKS_TOKEN`: Your Databricks Personal Access Token

Every pull request will automatically run `databricks bundle validate`, and merges to `main` will deploy updates directly to your workspace.

---

## Screenshots & Proof of Execution

### 1. Live Databricks App (Gold AUM Explorer & Dynamic HKID Masking)
![Databricks App UI](docs/screenshots/databricks_app_ui.png)

### 2. Lakeflow Declarative Pipeline (Medallion DAG & Data Quality Expectations)
![Lakeflow DLT Metrics](docs/screenshots/dlt_pipeline_metrics.png)

### 3. Unity Catalog End-to-End Lineage
![Unity Catalog Lineage](docs/screenshots/uc_lineage.png)
