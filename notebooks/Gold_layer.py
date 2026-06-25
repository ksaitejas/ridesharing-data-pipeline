# Databricks notebook source
# Gold Layer - Business Aggregations
# Create analytics-optimized tables for reporting and dashboards

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from pyspark.sql.functions import to_timestamp, col




# COMMAND ----------

spark = SparkSession.builder.appName("Gold_Layer_Analytics").getOrCreate()
gold_df = spark.read.format("delta").table("ride_catalogue.default.silver_ridesharing")

# COMMAND ----------

# Datetime standardization: Handle multiple format variations
# Uses coalesce to try multiple formats, falling back gracefully
gold_df.createOrReplaceTempView("gold_temp")

gold_df = spark.sql("""
    SELECT *,
    coalesce(
        try_to_timestamp(pickup_datetime, 'MM-dd-yyyy'),
        try_to_timestamp(pickup_datetime, 'yyyy/MM/dd HH:mm'),
        try_to_timestamp(pickup_datetime, 'MMMM dd, yyyy'),
        try_to_timestamp(pickup_datetime, 'MM/dd/yyyy'),
        try_to_timestamp(pickup_datetime, 'yyyy-MM-dd'),
        try_to_timestamp(pickup_datetime, 'dd/MM/yyyy'),
        try_to_timestamp(pickup_datetime, 'dd-MMM-yyyy'),
        try_to_timestamp(pickup_datetime, 'dd.MM.yyyy')
    ) as pickup_datetime_clean,
    coalesce( 
        try_to_timestamp(dropoff_datetime, 'MM-dd-yyyy'),
        try_to_timestamp(dropoff_datetime, 'yyyy/MM/dd HH:mm'),
        try_to_timestamp(dropoff_datetime, 'MMMM dd, yyyy'),
        try_to_timestamp(dropoff_datetime, 'MM/dd/yyyy'),
        try_to_timestamp(dropoff_datetime, 'yyyy-MM-dd'),
        try_to_timestamp(dropoff_datetime, 'dd/MM/yyyy'),
        try_to_timestamp(dropoff_datetime, 'dd-MMM-yyyy'),
        try_to_timestamp(dropoff_datetime, 'dd.MM.yyyy') 
    ) as dropoff_datetime_clean
    FROM gold_temp
""")

# COMMAND ----------

# Clean up original datetime columns
gold_df = gold_df.drop("pickup_datetime").drop("dropoff_datetime")

# COMMAND ----------

# Rename cleaned datetime columns
gold_df = gold_df \
    .withColumnRenamed("pickup_datetime_clean", "pickup_datetime") \
    .withColumnRenamed("dropoff_datetime_clean", "dropoff_datetime")

# COMMAND ----------

# Standardize datetime format for consistent reporting
gold_df = gold_df \
    .withColumn("pickup_datetime", date_format(col("pickup_datetime"), "yyyy-MM-dd HH:mm")) \
    .withColumn("dropoff_datetime", date_format(col("dropoff_datetime"), "yyyy-MM-dd HH:mm"))

# COMMAND ----------

# Extract temporal features for time-based analysis
gold_df = gold_df \
    .withColumn("pickup_hour", hour(col("pickup_datetime"))) \
    .withColumn("dropoff_hour", hour(col("dropoff_datetime")))

# COMMAND ----------

# Remove dropoff_hour (focusing on pickup patterns for analysis)
gold_df = gold_df.drop("dropoff_hour")

# COMMAND ----------

# Handle invalid/missing datetime values
gold_df = gold_df.fillna({
    "pickup_hour": -1,
    "pickup_datetime": "0000-00-00 00:00",
    "dropoff_datetime": "0000-00-00 00:00"
})

# COMMAND ----------
# DBTITLE 1, Driver Performance Metrics
# Aggregation 1: Revenue by driver
driver_revenue_summary = gold_df \
    .groupBy("driver_id", "driver_name") \
    .agg(round(sum("total_fare"), 2).alias("total_revenue")) \
    .orderBy("total_revenue", ascending=False)


# COMMAND ----------
# DBTITLE 1, Driver Quality Metrics
# Aggregation 2: Average rating by driver
driver_rating_summary = gold_df \
    .groupBy("driver_id", "driver_name") \
    .agg(round(avg("driver_rating"), 2).alias("avg_rating")) \
    .orderBy("avg_rating", ascending=False)

# COMMAND ----------
# DBTITLE 1, Vehicle Economics
# Aggregation 3: Revenue by vehicle type
vehicle_revenue_summary = gold_df \
    .groupBy("vehicle_type") \
    .agg(round(sum("total_fare"), 2).alias("total_revenue")) \
    .orderBy("total_revenue", ascending=False)

# COMMAND ----------
# DBTITLE 1, Rider Behavior Analysis
# Aggregation 4: Trip frequency by rider
rider_trip_summary = gold_df \
    .groupBy("rider_id", "rider_name") \
    .agg(count("trip_id").alias("total_rides")) \
    .orderBy("total_rides", ascending=False)

# COMMAND ----------
# DBTITLE 1, Payment Analysis
# Aggregation 5: Revenue by payment method
payment_revenue_summary = gold_df \
    .groupBy("payment_type") \
    .agg(round(sum("total_fare"), 2).alias("total_revenue")) \
    .orderBy("total_revenue", ascending=False)

# COMMAND ----------
# DBTITLE 1, Temporal Patterns
# Aggregation 6: Peak hours analysis
peak_hours_summary = gold_df \
    .filter(col("pickup_hour") != -1) \
    .groupBy("pickup_hour") \
    .agg(count("trip_id").alias("trip_count")) \
    .orderBy("trip_count", ascending=False)

# COMMAND ----------
# DBTITLE 1, Service Reliability
# Aggregation 7: Cancellation analysis
cancellation_summary = gold_df \
    .groupBy("cancellation_reason") \
    .agg(count("trip_id").alias("cancellation_count")) \
    .orderBy("cancellation_count", ascending=False)

# COMMAND ----------
# DBTITLE 1, Geospatial Analysis
# Aggregation 8: Popular pickup locations
top_pickup_summary = gold_df \
    .groupBy("pickup_location") \
    .agg(count("trip_id").alias("pickup_count")) \
    .orderBy("pickup_count", ascending=False)

# COMMAND ----------

# Aggregation 9: Popular dropoff locations
top_dropoff_summary = gold_df \
    .groupBy("dropoff_location") \
    .agg(count("trip_id").alias("dropoff_count")) \
    .orderBy("dropoff_count", ascending=False)

# COMMAND ----------
# DBTITLE 1, Platform Analytics
# Aggregation 10: OS platform distribution
platform_summary = gold_df \
    .groupBy("os_platform") \
    .agg(count("trip_id").alias("user_count")) \
    .orderBy("user_count", ascending=False)

# COMMAND ----------

# Aggregation 11: Surge zone effectiveness
surge_zone_summary = gold_df \
    .groupBy("surge_zone") \
    .agg(count("trip_id").alias("trip_count")) \
    .orderBy("trip_count", ascending=False)


# COMMAND ----------

# Preview base gold table
gold_df.display()

# COMMAND ----------
# DBTITLE 1, Persist All Gold Tables
# Write main gold table and all aggregations
# Each table is independently queryable for optimal dashboard performance

print("Persisting gold tables...")

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("ride_catalogue.default.gold_ridesharing")

driver_revenue_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.driver_revenue_summary")

rider_trip_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.rider_trip_summary")

driver_rating_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.driver_rating_summary")

vehicle_revenue_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.vehicle_revenue_summary")

payment_revenue_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.payment_revenue_summary")

peak_hours_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.peak_hours_summary")

cancellation_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.cancellation_summary")

top_pickup_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.top_pickup_summary")

top_dropoff_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.top_dropoff_summary")

platform_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.platform_summary")

surge_zone_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("ride_catalogue.default.surge_zone_summary")

print("✓ All gold tables persisted successfully")