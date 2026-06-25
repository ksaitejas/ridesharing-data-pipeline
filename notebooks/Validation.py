# Databricks notebook source
# Validation Layer - Data Quality Gates
# Automated quality checks to prevent bad data from reaching Gold layer

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from pyspark.sql.functions import to_timestamp, col




# COMMAND ----------

spark = SparkSession.builder.appName("Data_Quality_Validation").getOrCreate()
val_df = spark.read.format("delta").table("ride_catalogue.default.silver_ridesharing")

# COMMAND ----------

# Check 1: Row count threshold
# Ensures pipeline processed data successfully
row_count = val_df.count()
assert row_count > 0, "Validation Failed: No rows in silver table!"
print(f"✓ Row count check passed: {row_count:,} rows")

# COMMAND ----------

# Check 2: Primary key uniqueness
# Ensures deduplication logic worked correctly
duplicate_count = val_df.count() - val_df.dropDuplicates(["trip_id"]).count()
assert duplicate_count == 0, f"Validation Failed: {duplicate_count} duplicate trip_ids found!"
print(f"✓ Duplicate check passed: No duplicates found")

# COMMAND ----------

# Check 3: Business logic validation
# Negative fares indicate data corruption or processing errors
negative_fares = val_df.filter(col("total_fare") < 0).count()
assert negative_fares == 0, f"Validation Failed: {negative_fares} negative fares found!"
print(f"✓ Total fare check passed: No negative fares")

# COMMAND ----------

# Check 4: Schema completeness
# Ensures all expected columns exist after transformation
expected_cols = 33
actual_cols = len(val_df.columns)
assert actual_cols == expected_cols, f"Validation Failed: Expected {expected_cols} columns but got {actual_cols}!"
print(f"✓ Column count check passed: {actual_cols} columns")

# COMMAND ----------

# Check 5: Data type conformance
# Critical for downstream analytics and joins
expected_schema = {
    "trip_id": "string",
    "rider_id": "string",
    "driver_id": "string",
    "trip_duration_mins": "int",
    "pickup_lat": "double",
    "pickup_lng": "double",
    "dropoff_lat": "double",
    "dropoff_lng": "double",
    "distance_km": "double",
    "base_fare": "double",
    "surge_multiplier": "double",
    "tip": "double",
    "total_fare": "double",
    "driver_rating": "double",
    "rider_rating": "double",
    "promo_discount": "double"
}

actual_schema = dict(val_df.dtypes)

for col_name, expected_type in expected_schema.items():
    assert actual_schema[col_name] == expected_type, \
        f"Validation Failed: {col_name} should be {expected_type} but got {actual_schema[col_name]}!"

print("✓ Data type check passed: All columns have correct types")

# COMMAND ----------

# Check 6: Null checks on critical business keys
# These fields are required for downstream joins and aggregations
critical_cols = ["trip_id", "rider_id", "driver_id"]
for col_name in critical_cols:
    null_count = val_df.filter(col(col_name).isNull()).count()
    assert null_count == 0, f"Validation Failed: {null_count} nulls found in {col_name}!"
print("✓ Null check passed: No nulls in critical columns")

# COMMAND ----------

# Check 7: Rating range validation
# Business constraint: ratings must be between 1-5
invalid_ratings = val_df.filter(
    (col("driver_rating") < 1) | (col("driver_rating") > 5) |
    (col("rider_rating") < 1) | (col("rider_rating") > 5)
).count()
assert invalid_ratings == 0, f"Validation Failed: {invalid_ratings} invalid ratings found!"
print("✓ Rating range check passed: All ratings between 1-5")

# COMMAND ----------

# Check 8: Positive value constraints
# Distance and duration must be positive for valid trips
invalid_values = val_df.filter(
    (col("distance_km") <= 0) | (col("trip_duration_mins") <= 0)
).count()
assert invalid_values == 0, f"Validation Failed: {invalid_values} invalid values found!"
print("✓ Positive values check passed: All values are positive")

print("\n" + "="*50)
print("ALL VALIDATION CHECKS PASSED ✓")
print("Data quality approved for Gold layer processing")
print("="*50)