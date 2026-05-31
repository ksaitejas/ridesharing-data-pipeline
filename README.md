## 🚗 Ridesharing Data Engineering Pipeline ##
Show Image Show Image Show Image Show Image Show Image
A complete end-to-end data engineering pipeline built using Medallion Architecture (Bronze → Silver → Gold) on Databricks, orchestrated with Apache Airflow and Databricks Workflows, visualized with Power BI.

## 📑 Table of Contents ##

Architecture
Tech Stack
Project Structure
Bronze Layer
Silver Layer
Validation Layer
Gold Layer
Airflow DAG
Power BI Dashboard
Author


## 🏗️ Architecture ##
CSV File → Bronze Layer → Silver Layer → Validation → Gold Layer → Power BI

## 🛠️ Tech Stack ##
ToolPurposeDatabricksData processing and storagePySparkBig data processingSQLData queryingNumPy & PandasData manipulationApache AirflowPipeline orchestrationDatabricks WorkflowsReal pipeline orchestrationPower BIData visualizationDelta LakeData storage formatGitHubVersion control

## 📁 Project Structure ##
ridesharing-pipeline/
├── rides_pipeline.py
├── notebooks/
│   ├── Bronze_layer.py
│   ├── Silver_layer.py
│   ├── Validation.py
│   └── Gold_layer.py
├── screenshots/
└── Ridesharing_dashboard.pbix

## 🥉 Bronze Layer ##

Ingests raw CSV data into Databricks
Saves as Delta table bronze_ridesharing


## 🥈 Silver Layer ##

Drops duplicates on trip_id
Handles null values
Fixes data types
Filters invalid data
Standardizes text columns to lowercase
Filters invalid ratings (1-5)


## ✅ Validation Layer ##

Row count check
Duplicate check
Null check on critical columns
Data type validation
Rating range validation
Positive values check


## 🥇 Gold Layer ##

Revenue per driver
Rides per rider
Average driver rating
Revenue by vehicle type
Revenue by payment type
Peak hours analysis
Cancellation analysis
Top pickup/dropoff locations
OS platform analysis
Surge zone analysis


## ✈️ Airflow DAG ##
Bronze → Silver → Validation → Gold

## 📊 Power BI Dashboard ##
Admin Dashboard
Show Image
Revenue Analysis
Show Image
Ride Analysis
Show Image
Cancellation Analysis
Show Image

## 👤 Author ##
Faheem Ahmad

GitHub: FaheemAhmad991
Email: faheemnadeem991@gmail.com
