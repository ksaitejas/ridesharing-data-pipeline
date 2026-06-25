# Ridesharing Data Pipeline

End-to-end data engineering pipeline implementing Medallion Architecture on Databricks. Orchestrates multi-stage ETL workflows with Apache Airflow, ensuring data quality through automated validation gates.

## Architecture

```
Raw CSV → Bronze Layer → Silver Layer → Validation → Gold Layer
```

**Medallion Architecture Pattern:**
- **Bronze**: Raw data ingestion
- **Silver**: Cleaned and transformed data
- **Validation**: Quality gates and data checks
- **Gold**: Business-level aggregations

**Design Principles:**
- Idempotent transformations for reliable re-runs
- Quality gates between layers
- Delta Lake for ACID transactions

## Tech Stack

- **Data Processing**: PySpark, Delta Lake
- **Platform**: Databricks
- **Orchestration**: Apache Airflow
- **Languages**: Python, SQL


## Project Structure

```
├── rides_pipeline.py          # Airflow DAG
├── notebooks/
│   ├── Bronze_layer.py       # Raw data ingestion
│   ├── Silver_layer.py       # Data transformation
│   ├── Validation.py         # Quality checks
│   └── Gold_layer.py         # Aggregations
└── README.md
```

## Pipeline Layers

### Bronze Layer
- Raw data ingestion from CSV
- Schema inference and validation
- Stored as Delta table
- Preserves original data for auditability

### Silver Layer
**Data cleaning and transformation:**
- Deduplication by trip_id
- Null handling strategies
- Data type enforcement
- Business rule validation
- Text standardization
- Geospatial precision rounding

### Validation Layer
**Quality checks (pipeline fails if assertions fail):**
- Row count validation
- Duplicate detection
- Null checks on critical columns
- Data type conformance
- Range validation
- Business logic constraints

### Gold Layer
**Business aggregations:**
- Driver performance metrics
- Rider behavior analysis
- Vehicle type profitability
- Payment method distribution
- Temporal patterns
- Geospatial analysis
- Platform usage metrics
- Surge pricing analysis

## Setup

**Prerequisites:**
- Databricks workspace
- Apache Airflow with Databricks provider

**Steps:**
1. Upload notebooks to Databricks workspace at `/Workspace/Ridesharing/`
2. Configure Airflow connection: `databricks_default`
3. Set Airflow variable: `databricks_cluster_id`
4. Deploy `rides_pipeline.py` to Airflow DAGs folder
5. Trigger DAG (scheduled daily at 2 AM UTC)
