## 🚗 Ridesharing Analytics Pipeline ##

Production-ready data engineering pipeline implementing the Medallion Architecture pattern on Databricks. Orchestrates multi-stage ETL workflows with Apache Airflow, ensuring data quality through automated validation gates.

Built to demonstrate proficiency in distributed data processing, pipeline orchestration, and modern data lakehouse patterns.

## 🏗️ Architecture ##

```
Raw CSV Data → Bronze (Raw) → Silver (Cleaned) → Validation (Quality Gates) → Gold (Analytics) → BI Layer
```

**Design Principles**:
- Idempotent transformations for reliable re-runs
- Quality gates between layers to prevent bad data propagation
- Separation of concerns (ingestion, transformation, validation, aggregation)
- Delta Lake format for ACID transactions and time travel

## 🛠️ Tech Stack ##

**Data Processing**: Databricks, PySpark, Delta Lake  
**Orchestration**: Apache Airflow (DatabricksSubmitRunOperator)  
**Languages**: Python, SQL  
**Infrastructure**: DBFS (cloud storage), Git  

**Core Libraries**: PySpark SQL & DataFrame API


## 📁 Project Structure ##
```
├── rides_pipeline.py              # Airflow DAG with Databricks operators
├── notebooks/
│   ├── Bronze_layer.py           # Raw data ingestion layer
│   ├── Silver_layer.py           # Data quality & transformation
│   ├── Validation.py             # Automated quality checks
│   └── Gold_layer.py             # Business-level aggregations
├── README.md                      # Project documentation
└── .gitignore                     # Git ignore patterns
```

## 🥉 Bronze Layer ##

**Purpose**: Raw data ingestion with minimal transformation

- Reads CSV files from configured source path
- Schema inference with type validation
- Writes to Delta format: `bronze_ridesharing` table
- Preserves original data structure for auditability

## 🥈 Silver Layer ##

**Purpose**: Cleaned, conformed data ready for analytics

**Transformations**:
- Deduplication by `trip_id` (idempotent operations)
- Null handling with context-aware strategies:
  - Critical fields: drop records
  - Optional fields: default values or mean imputation
- Data type enforcement and casting
- Business rule validation (positive fares, valid ratings)
- Text standardization (lowercase, trimming)
- Geospatial precision rounding (6 decimal places)

## ✅ Validation Layer ##

**Purpose**: Automated quality gates to prevent bad data propagation

**Checks** (pipeline fails if any assertion fails):
- Row count threshold validation
- Duplicate detection on primary keys
- Null checks on critical business columns
- Data type conformance to expected schema
- Range validation (ratings between 1-5)
- Business logic constraints (positive monetary values)

Acts as a quality firewall between Silver and Gold layers.

## 🥇 Gold Layer ##

**Purpose**: Business-optimized aggregations for analytics and reporting

**Materialized Views**:
- Driver performance metrics (revenue, ratings)
- Rider behavior analysis (trip frequency)
- Vehicle type profitability breakdown
- Payment method distribution
- Temporal patterns (peak hours, cancellation trends)
- Geospatial analysis (top pickup/dropoff zones)
- Platform usage metrics (OS distribution)
- Surge pricing effectiveness

Each aggregation is persisted as a separate Delta table for optimal query performance.

---

## 📊 Analytics Layer ## 

Gold layer tables are designed for consumption by:
- BI tools (Tableau, Looker, Power BI)
- Data science workflows
- Operational dashboards
- ML feature stores

Each table is independently queryable with optimized schemas for fast analytics queries.

---

## 🚀 Setup & Execution ##

**Prerequisites**:
- Databricks workspace (Community or Enterprise edition)
- Apache Airflow (2.0+) with Databricks provider
- (Optional) BI tool for visualization

**Pipeline Execution**:
1. Upload notebooks to Databricks workspace
2. Configure Airflow connection (`databricks_default`)
3. Set Airflow variable: `databricks_cluster_id`
4. Deploy `rides_pipeline.py` to Airflow DAGs folder
5. Trigger DAG manually or wait for scheduled run (2 AM daily)

**Monitoring**:
- Airflow UI: Pipeline execution and task logs
- Databricks Jobs: Notebook run history and Spark metrics
- Query Gold tables directly via Databricks SQL

---

## 🎯 Key Learnings ##

- Implementing **Medallion Architecture** for data quality layers
- Orchestrating multi-stage **ETL workflows** with Airflow operators
- PySpark transformations at scale with **Delta Lake ACID properties**
- Building **idempotent data pipelines** for reliable re-runs
- Automated **quality gates** to prevent bad data propagation


## 👤 Author ##
Kamma Sai Tejas

LinkedIn: linkedin.com/in/sai-tejas-kamma  
Email: ksaitejas26@gmail.com
