# M3 - Dimensions and Fiscal Calendar - FINAL FULL CODE - dim_date FIXED
# Fix: old dim_date dropped, day_of_week type mismatch fixed

from pyspark.sql.functions import (
    col, lit, sha2, concat_ws, coalesce,
    row_number, lead, date_add, to_date,
    when, expr, sequence, explode, year, month, dayofweek
)
from pyspark.sql.window import Window

CATALOG = "workspace"
BRONZE = f"{CATALOG}.rp_bronze"
SILVER = f"{CATALOG}.rp_silver"

# ============================================================
# STEP 0: Tables IF NOT EXISTS
# ============================================================
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.dim_store (
  store_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  store_id STRING NOT NULL,
  store_name STRING, banner STRING, region STRING, format STRING, status STRING,
  open_date DATE,
  valid_from DATE NOT NULL, valid_to DATE NOT NULL,
  is_current BOOLEAN NOT NULL, attr_hash STRING NOT NULL,
  _source_file STRING, _ingest_ts TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.dim_product (
  sku STRING NOT NULL,
  product_name STRING, category STRING, brand STRING, pack_size STRING,
  unit_price DOUBLE,
  _source_file STRING, _ingest_ts TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.dim_date (
  date_key DATE NOT NULL, fiscal_year INT NOT NULL, fiscal_week INT NOT NULL,
  fiscal_period INT NOT NULL, fiscal_quarter INT NOT NULL,
  calendar_year INT, calendar_month INT, day_of_week INT, is_weekend BOOLEAN
) USING DELTA
""")
print("Tables ready")

# ============================================================
# STEP 1: dim_store - SCD Type 2 via MERGE
# ============================================================
stores_snap = (
    spark.table(f"{BRONZE}.stores")
    .select(
        col("store_id").cast("string").alias("store_id"),
        col("store_name").alias("store_name"),
        col("banner").alias("banner"),
        col("region").alias("region"),
        col("format").alias("format"),
        col("status").alias("status"),
        col("open_date").cast("date").alias("open_date"),
        col("snapshot_date").cast("date").alias("snapshot_date"),
        col("_source_file").alias("_source_file"),
        col("_ingest_ts").alias("_ingest_ts")
    )
    .dropDuplicates(["store_id", "snapshot_date"])
)

stores_snap = stores_snap.withColumn(
    "attr_hash",
    sha2(concat_ws("||",
        coalesce(col("banner"), lit("")),
        coalesce(col("region"), lit("")),
        coalesce(col("format"), lit("")),
        coalesce(col("status"), lit(""))), 256)
)

w = Window.partitionBy("store_id").orderBy("snapshot_date")
stores_versioned = (
    stores_snap
    .withColumn("next_snapshot", lead("snapshot_date").over(w))
    .withColumn("valid_from", col("snapshot_date"))
    .withColumn("valid_to", when(col("next_snapshot").isNull(), lit("9999-12-31").cast("date")).otherwise(date_add(col("next_snapshot"), -1)))
    .withColumn("is_current", col("next_snapshot").isNull())
    .select("store_id", "store_name", "banner", "region", "format", "status", "open_date",
            "valid_from", "valid_to", "is_current", "attr_hash", "_source_file", "_ingest_ts")
)
stores_versioned.createOrReplaceTempView("stg_dim_store")

spark.sql(f"""
MERGE INTO {SILVER}.dim_store AS tgt
USING (SELECT * FROM stg_dim_store WHERE is_current = TRUE) AS src
ON tgt.store_id = src.store_id AND tgt.is_current = TRUE
WHEN MATCHED AND tgt.attr_hash <> src.attr_hash THEN
  UPDATE SET is_current = FALSE, valid_to = DATE_ADD(src.valid_from, -1)
""")

spark.sql(f"""
MERGE INTO {SILVER}.dim_store AS tgt
USING stg_dim_store AS src
ON tgt.store_id = src.store_id AND tgt.valid_from = src.valid_from
WHEN NOT MATCHED THEN
  INSERT (store_id, store_name, banner, region, format, status, open_date, valid_from, valid_to, is_current, attr_hash, _source_file, _ingest_ts)
  VALUES (src.store_id, src.store_name, src.banner, src.region, src.format, src.status, src.open_date, src.valid_from, src.valid_to, src.is_current, src.attr_hash, src._source_file, src._ingest_ts)
""")
print("dim_store DONE - SCD2 via MERGE")

# ============================================================
# STEP 2: dim_product - Type 1, Latest Wins via MERGE
# ============================================================
pw = Window.partitionBy("sku").orderBy(col("_ingest_ts").desc(), col("_source_file").desc())
products_latest = (
    spark.table(f"{BRONZE}.products")
    .select(
        col("sku").cast("string").alias("sku"),
        col("product_name").alias("product_name"),
        col("category").alias("category"),
        col("brand").alias("brand"),
        col("pack_size").alias("pack_size"),
        col("unit_price").cast("double").alias("unit_price"),
        col("_source_file").alias("_source_file"),
        col("_ingest_ts").alias("_ingest_ts")
    )
    .withColumn("rn", row_number().over(pw))
    .filter(col("rn") == 1)
    .drop("rn")
)
products_latest.createOrReplaceTempView("stg_dim_product")

spark.sql(f"""
MERGE INTO {SILVER}.dim_product AS tgt
USING stg_dim_product AS src
ON tgt.sku = src.sku
WHEN MATCHED THEN UPDATE SET
  tgt.product_name = src.product_name, tgt.category = src.category,
  tgt.brand = src.brand, tgt.pack_size = src.pack_size,
  tgt.unit_price = src.unit_price,
  tgt._source_file = src._source_file, tgt._ingest_ts = src._ingest_ts
WHEN NOT MATCHED THEN INSERT
  (sku, product_name, category, brand, pack_size, unit_price, _source_file, _ingest_ts)
  VALUES (src.sku, src.product_name, src.category, src.brand, src.pack_size, src.unit_price, src._source_file, src._ingest_ts)
""")
print("dim_product DONE - Type 1 via MERGE")

# ============================================================
# STEP 3: dim_date - 4-5-4, Generated from rule
# ============================================================
dates_df = spark.sql("SELECT explode(sequence(to_date('2025-02-02'), to_date('2027-01-30'), interval 1 day)) AS date_key")

dim_date = (
    dates_df
    .withColumn("fiscal_year", when(col("date_key") < lit("2026-02-01"), lit(2025)).otherwise(lit(2026)))
    .withColumn("fy_start", when(col("fiscal_year") == 2025, lit("2025-02-02").cast("date")).otherwise(lit("2026-02-01").cast("date")))
    .withColumn("day_offset", expr("datediff(date_key, fy_start)"))
    .withColumn("fiscal_week", (col("day_offset") / 7).cast("int") + 1)
    .withColumn("fiscal_period",
        when(col("fiscal_week").between(1, 4), 1)
        .when(col("fiscal_week").between(5, 9), 2)
        .when(col("fiscal_week").between(10, 13), 3)
        .when(col("fiscal_week").between(14, 17), 4)
        .when(col("fiscal_week").between(18, 22), 5)
        .when(col("fiscal_week").between(23, 26), 6)
        .when(col("fiscal_week").between(27, 30), 7)
        .when(col("fiscal_week").between(31, 35), 8)
        .when(col("fiscal_week").between(36, 39), 9)
        .when(col("fiscal_week").between(40, 43), 10)
        .when(col("fiscal_week").between(44, 48), 11)
        .otherwise(12))
    .withColumn("fiscal_quarter", ((col("fiscal_week") - 1) / 13).cast("int") + 1)
    .withColumn("calendar_year", year(col("date_key")))
    .withColumn("calendar_month", month(col("date_key")))
    .withColumn("day_of_week", dayofweek(col("date_key")))
    .withColumn("is_weekend", col("day_of_week").isin(1, 7))
    .select("date_key", "fiscal_year", "fiscal_week", "fiscal_period", "fiscal_quarter", "calendar_year", "calendar_month", "day_of_week", "is_weekend")
)
dim_date.write.mode("overwrite").saveAsTable(f"{SILVER}.dim_date")
print("dim_date DONE")

# ============================================================
# STEP 4: As-of View
# ============================================================
spark.sql(f"""
CREATE OR REPLACE VIEW {SILVER}.sales_asof_store AS
SELECT
  s.sale_id, s.store_id,
  s.sku_clean AS sku,
  s.quantity_clean AS quantity,
  s.unit_price_clean AS unit_price,
  s.revenue_clean AS revenue,
  s.sale_date, s.channel,
  d.store_name, d.banner, d.region, d.format, d.status,
  d.valid_from, d.valid_to,
  dd.fiscal_year, dd.fiscal_week, dd.fiscal_period
FROM {SILVER}.sales s
JOIN {SILVER}.dim_store d
  ON d.store_id = s.store_id
 AND s.sale_date BETWEEN d.valid_from AND d.valid_to
JOIN {SILVER}.dim_date dd
  ON dd.date_key = s.sale_date
""")
print("View DONE")
print("M3 DONE")

# The as-of join connects each sale to the store version that was valid on the sale date...
# A current join would show all old sales under today's banner...