# Databricks notebook source
# Silver Layer - Data Quality & Transformation
# Clean, standardize, and prepare data for analytics

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from pyspark.sql.functions import to_timestamp, col




# COMMAND ----------

spark = SparkSession.builder.appName("Silver_Layer_Transformation").getOrCreate()
silver_df = spark.read.format("delta").table("ride_catalogue.default.bronze_ridesharing")

# COMMAND ----------

# Step 1: Remove exact duplicates based on trip_id (business key)
# Ensures idempotency - safe to re-run without data duplication
silver_df = silver_df.dropDuplicates(["trip_id"])


# COMMAND ----------
# DBTITLE 1,Null Handling Strategy
# Step 2: Handle missing values with business logic
# Critical fields: Drop records (data integrity requirement)
# Optional fields: Intelligent defaults or imputation
silver_df = silver_df.dropna(subset=["trip_id","rider_id","driver_id"])
silver_df = silver_df.fillna({"cancellation_reason":"No_Reason",
                              "promo_code":"No_Promo",
                              "promo_discount":0,
                              "os_platform":"Unknown",
                              "rider_name":"Unknown",
                              "rider_email":"Unknown",
                              "payment_type":"Unknown",
                              "surge_zone":"Unknown",
                              "driver_name":"Unknown",
                              "rider_phone":"Unknown",
                              "driver_phone":"Unknown",
                              "pickup_location":"Unknown",
                              "dropoff_location":"Unknown",
                              "vehicle_type":"Unknown",
                              "vehicle_plate":"Unknown",
                              "ride_status": "Unknown",
                              "dropoff_datetime":"Unknown",
                              "pickup_datetime":"Unknown",
                              "tip": 0
                              })

# COMMAND ----------

# Step 3: Apply business rule filters
# Remove invalid transactions (negative or zero values indicate data quality issues)
silver_df = silver_df.filter(
    (col("total_fare") > 0) & 
    (col("distance_km") > 0) & 
    (col("trip_duration_mins") > 0)
)

# COMMAND ----------

# Step 4: Text standardization for consistent analytics
# Lowercase transformation ensures case-insensitive grouping
silver_df = silver_df \
    .withColumn("vehicle_type", lower(col("vehicle_type"))) \
    .withColumn("payment_type", lower(col("payment_type"))) \
    .withColumn("ride_status", lower(col("ride_status")))

# COMMAND ----------

# Step 5: Rating validation (business constraint: 1-5 scale)
silver_df = silver_df.filter(
    col("driver_rating").between(1, 5) & 
    col("rider_rating").between(1, 5)
)

# COMMAND ----------

# silver_df = silver_df.withColumn("pickup_hour",hour(col("pickup_datetime")))\
#                      .withColumn("pickup_date",to_date(col("pickup_datetime")))


# COMMAND ----------
# DBTITLE 1,Geospatial Data Imputation
# Step 6: Handle missing coordinates with mean imputation
# Alternative: could use median or more sophisticated spatial algorithms
pickup_lat_mean  = silver_df.select(mean("pickup_lat")).collect()[0][0]
pickup_lng_mean  = silver_df.select(mean("pickup_lng")).collect()[0][0]
dropoff_lat_mean = silver_df.select(mean("dropoff_lat")).collect()[0][0]
dropoff_lng_mean = silver_df.select(mean("dropoff_lng")).collect()[0][0]
silver_df = silver_df.fillna({"pickup_lat":pickup_lat_mean,"pickup_lng":pickup_lng_mean,"dropoff_lat":dropoff_lat_mean,"dropoff_lng":dropoff_lng_mean})


# COMMAND ----------

# Step 7: Standardize geospatial precision (6 decimal places ≈ 0.11m accuracy)
# Reduces storage footprint while maintaining sufficient precision for analytics
silver_df = silver_df \
    .withColumn("pickup_lat", round(col("pickup_lat"), 6)) \
    .withColumn("pickup_lng", round(col("pickup_lng"), 6)) \
    .withColumn("dropoff_lat", round(col("dropoff_lat"), 6)) \
    .withColumn("dropoff_lng", round(col("dropoff_lng"), 6))

# COMMAND ----------

silver_df.printSchema()

# COMMAND ----------

silver_df.dtypes

# COMMAND ----------


# silver_df.select([count(when(col(c).isNull(), c)).alias(c) for c in silver_df.columns]).display()

# COMMAND ----------
# DBTITLE 1,Pricing Data Imputation
# Step 8: Handle missing pricing fields
# Use median for base_fare (robust to outliers), mean for surge_multiplier
base_fare_median = float(silver_df.approxQuantile("base_fare", [0.5], 0.0)[0])
surge_multiplier_mean = float(silver_df.select(mean("surge_multiplier")).collect()[0][0])

silver_df = silver_df.fillna({"base_fare": base_fare_median, "surge_multiplier": surge_multiplier_mean})

# COMMAND ----------

# Step 9: Round surge multiplier for cleaner aggregations
silver_df = silver_df.withColumn("surge_multiplier", round(col("surge_multiplier"), 1))

# COMMAND ----------

# Schema verification after transformations
silver_df.printSchema()

# COMMAND ----------

# Data preview for quality check
silver_df.display()

# COMMAND ----------

# Step 10: Additional text standardization for categorical fields
silver_df = silver_df \
    .withColumn("surge_zone", lower(col("surge_zone"))) \
    .withColumn("pickup_location", lower(col("pickup_location"))) \
    .withColumn("dropoff_location", lower(col("dropoff_location"))) \
    .withColumn("os_platform", lower(col("os_platform"))) \
    .withColumn("promo_code", lower(col("promo_code")))

# COMMAND ----------

# Persist cleaned data to Silver layer
# Mode: overwrite ensures idempotency for scheduled pipeline runs
silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("ride_catalogue.default.silver_ridesharing")
