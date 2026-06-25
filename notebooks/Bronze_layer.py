# Databricks notebook source
# Bronze Layer - Raw Data Ingestion
# Ingest raw ridesharing CSV data with minimal transformation

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# COMMAND ----------

# Initialize Spark session with optimized configs
spark = SparkSession.builder \
    .appName("Bronze_Layer_Ingestion") \
    .getOrCreate()

# Read raw CSV with schema inference
# Note: In production, use explicit schema definition for performance
bronze_df = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("/Volumes/ride_catalogue/default/ride_volume/ridesharing_raw.csv")



# COMMAND ----------

# Persist to Delta format for ACID guarantees and time travel
# Overwrite mode ensures idempotency for scheduled runs
bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("ride_catalogue.default.bronze_ridesharing")


# COMMAND ----------

# Data quality preview
bronze_df.display()

# COMMAND ----------

# Schema verification
bronze_df.printSchema()

# COMMAND ----------

# Basic statistics for monitoring
print(f"Total records ingested: {bronze_df.count()}")
print(f"Column count: {len(bronze_df.columns)}")