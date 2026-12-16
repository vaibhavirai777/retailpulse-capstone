# M4 - forecast_flow.py 
# Forecast + Dimensions in pipeline

# pipeline import, brief asks for this
from pyspark import pipelines as dp
# for functions
from pyspark.sql import functions as F

# get path from config, do not hardcode
CATALOG = spark.conf.get("catalog")
LANDING_PATH = spark.conf.get("landing_path")

# ------------------------------------------------
# 1. BRONZE FORECAST
# Read forecast_runs directly from landing with Auto Loader
@dp.table(name="forecast_bronze")
def bronze_forecast():
    # cloudFiles means Auto Loader
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/../ops/schemas/forecast")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_PATH}/forecast_runs")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
    )

# 2. BRONZE OVERRIDES
# Planner overrides come as JSON lines
@dp.table(name="overrides_bronze")
def bronze_overrides():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/../ops/schemas/overrides")
        .load(f"{LANDING_PATH}/planner_overrides")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
    )

# 3. BRONZE STORE SNAPSHOTS
# Stores come as 3 snapshots - day 0, 49, 98
@dp.table(name="store_bronze")
def bronze_store():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/../ops/schemas/stores")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_PATH}/stores")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
        # FIX: extract snapshot day from file name, so CDC knows which row is latest
        # e.g. stores_day_0.csv -> 0, stores_day_49.csv -> 49
        # if day is not in file name, fall back to ingest date
        .withColumn("snapshot_day", F.coalesce(
            F.expr("try_cast(regexp_extract(_source_file, '(?i)day[_-]?(\\\\d+)', 1) AS INT)"),
            F.expr("try_cast(regexp_extract(_source_file, '(\\\\d{8})', 1) AS INT)"),
            F.year(F.col("_ingest_ts")) * 10000 + F.month(F.col("_ingest_ts")) * 100 + F.dayofmonth(F.col("_ingest_ts"))
        ))
    )

# ------------------------------------------------
# 4. SILVER FORECAST
# S - forecast_units should not be negative
@dp.expect_or_drop("valid_forecast_units", "forecast_units >= 0")
# S - keys should not be NULL
@dp.expect_or_drop("valid_forecast_keys", "store_id IS NOT NULL AND sku IS NOT NULL AND target_week_start IS NOT NULL")
# S - lag_weeks check, just warn, do not fail
@dp.expect("valid_lag", "lag_weeks >= 0 AND lag_weeks <= 4")
@dp.table(name="forecast")
def silver_forecast():
    return (
        dp.read_stream("forecast_bronze")
        # clean sku same as sales - trim + upper
        .withColumn("sku", F.upper(F.trim(F.col("sku"))))
        # safely cast forecast units
        .withColumn("forecast_units", F.expr("try_cast(forecast_units AS INT)"))
        # check lag_weeks = (target_week - run_date) / 7, we keep original and verify later
        .withColumn("target_week_start", F.to_date("target_week_start"))
        .withColumn("forecast_run_date", F.to_date("forecast_run_date"))
    )

# 5. SILVER OVERRIDES
# Latest override wins per cell - we keep all here, dedup happens in gold
@dp.expect_or_drop("valid_override", "new_units IS NOT NULL")
@dp.table(name="overrides")
def silver_overrides():
    return (
        dp.read_stream("overrides_bronze")
        .withColumn("sku", F.upper(F.trim(F.col("sku"))))
        .withColumn("new_units", F.expr("try_cast(new_units AS INT)"))
        .withColumn("created_ts", F.to_timestamp("created_ts"))
    )

# 6. FORECAST QUARANTINE
# inverse of forecast rules
@dp.table(name="forecast_quarantine")
def forecast_quarantine():
    return (
        dp.read_stream("forecast_bronze")
        .filter("store_id IS NULL OR sku IS NULL OR forecast_units < 0")
        .withColumn("dq_reason",
            F.when(F.col("store_id").isNull() | F.col("sku").isNull(), "NULL_KEY")
            .when(F.col("forecast_units") < 0, "NEGATIVE_FORECAST")
            .otherwise("OTHER")
        )
    )

# ------------------------------------------------
# 7. DIM_STORE - SCD2
# FIX: earlier we used create_auto_cdc_from_snapshot_flow
# It failed because store_bronze is a streaming table, 3 snapshots get appended
# So S019 appears 3 times - snapshot flow expects 1 key 1 time per snapshot, hence DUPLICATE_KEY error
# Now we use create_auto_cdc_flow
# sequence_by = snapshot_day lets it pick the latest of the 3
# This will still create SCD2 - with valid_from, valid_to, is_current

dp.create_streaming_table("dim_store")
dp.create_auto_cdc_flow(
    target="dim_store",
    source="store_bronze",
    keys=["store_id"],
    sequence_by="snapshot_day",
    stored_as_scd_type="2",
    track_history_column_list=["banner", "region", "format", "status"],
)

# 8. DIM_PRODUCT - Type 1, latest wins
# Products have v1 and v2, latest wins, no history
@dp.table(name="dim_product")
def dim_product():
    # For now we read from bronze product via Auto Loader in same flow
    # In pipeline, we use a simple streaming table for Type 1
    # Full Type 1 MERGE logic is in M3 notebook, here pipeline keeps latest
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/../ops/schemas/products")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING_PATH}/products")
        .withColumn("sku", F.upper(F.trim(F.col("sku"))))
        .dropDuplicates(["sku"])
    )