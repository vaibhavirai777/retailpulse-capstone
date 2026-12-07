from pyspark.sql import functions as F
from pyspark.sql.functions import col
from pyspark.sql.window import Window

# ---------- CONFIG - Brief Compliant ----------
BRONZE_SALES = "workspace.rp_bronze.sales"
BRONZE_STORES = "workspace.rp_bronze.stores"
SILVER_TABLE = "workspace.rp_silver.sales"
QUARANTINE_TABLE = "workspace.rp_silver.sales_quarantine"
# Brief Sec 2: Checkpoints at rp_landing.ops/chk/<table>
# Batch mode does not use a checkpoint, but the path is kept as per the brief
CHECKPOINT_PATH = "/Volumes/workspace/rp_landing/ops/chk/silver_sales"

# ---------- SCHEMA ----------
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.rp_silver")

spark.sql(f"DROP TABLE IF EXISTS {SILVER_TABLE}")
spark.sql(f"DROP TABLE IF EXISTS {QUARANTINE_TABLE}")

# ---------- SILVER TABLE ----------
# Layout justification: Gold queries filter by sale_date + store_id, hence CLUSTER BY on those columns
spark.sql(f"""
CREATE TABLE {SILVER_TABLE} (
  sale_id STRING,
  sku_clean STRING,
  store_id STRING,
  channel STRING,
  sale_date DATE,
  quantity_clean INT,
  unit_price_clean DOUBLE,
  revenue_clean DOUBLE,
  promo_flag STRING,
  event_ts TIMESTAMP,
  _source_file STRING,
  _ingest_ts TIMESTAMP
) USING DELTA
CLUSTER BY (sale_date, store_id)
""")

spark.sql(f"""
CREATE TABLE {QUARANTINE_TABLE} (
  sale_id STRING,
  sku STRING,
  store_id STRING,
  channel STRING,
  sale_date STRING,
  quantity STRING,
  unit_price STRING,
  promo_flag STRING,
  event_ts TIMESTAMP,
  dq_reason STRING,
  _source_file STRING,
  _ingest_ts TIMESTAMP
) USING DELTA
""")

# ---------- PROCESS BATCH ----------
def process_batch(batch_df, batch_id):
    if batch_df.limit(1).count() == 0:
        print(f"Batch {batch_id}: Empty, skipping")
        return

    # S8: Deduplication - keep the row with the latest event_ts per sale_id
    w = Window.partitionBy("sale_id").orderBy(col("event_ts").desc())
    deduped = batch_df.withColumn("rn", F.row_number().over(w)).filter(col("rn") == 1).drop("rn")

    # S5 + S6 + S7: Cleaning
    cleaned = (
        deduped
        .withColumn("sku_clean", F.upper(F.trim(col("sku"))))
        .withColumn("quantity_clean", F.expr("try_cast(quantity as int)"))
        .withColumn("unit_price_clean", F.expr("try_cast(unit_price as double)"))
        .withColumn("revenue_clean", col("quantity_clean") * col("unit_price_clean"))
        .withColumn("sale_date_clean", F.expr("coalesce(try_to_date(sale_date, 'yyyy-MM-dd'), try_to_date(sale_date, 'dd/MM/yyyy'))"))
    )

    # S4: Orphan check - store_id must exist in a store snapshot
    stores_df = spark.table(BRONZE_STORES).select("store_id").distinct()
    valid_base = cleaned.join(F.broadcast(stores_df), on="store_id", how="leftsemi")

    # Valid rows: S2 + S3
    # S2: store_id / sku must not be NULL
    # S3: Only quantity < 0 is quarantined, quantity = 0 is allowed
    valid = valid_base.filter(
        (col("sale_id").isNotNull()) &
        (col("sku_clean").isNotNull()) &
        (col("quantity_clean").isNotNull()) & (col("quantity_clean") >= 0) &
        (col("unit_price_clean").isNotNull()) & (col("unit_price_clean") >= 0) &
        (col("sale_date_clean").isNotNull())
    )

    # Quarantine - Exact dq_reason values from Brief Sec 5.2
    quarantine = cleaned.join(valid.select("sale_id"), on="sale_id", how="left_anti")
    quarantine_with_reason = quarantine.withColumn(
        "dq_reason",
        F.when(col("sale_id").isNull() | col("sku_clean").isNull() | col("store_id").isNull(), "NULL_KEY")
        .when(col("quantity_clean") < 0, "NEGATIVE_QTY")
        .when(col("unit_price_clean").isNull() | col("sale_date_clean").isNull() | col("quantity_clean").isNull(), "NULL_KEY")
        .otherwise("ORPHAN_STORE")
    )

    silver_final = valid.select(
        col("sale_id"),
        col("sku_clean"),
        col("store_id"),
        col("channel"),
        col("sale_date_clean").alias("sale_date"),
        col("quantity_clean"),
        col("unit_price_clean"),
        col("revenue_clean"),
        col("promo_flag"),
        col("event_ts"),
        col("_source_file"),
        col("_ingest_ts")
    )

    quarantine_final = quarantine_with_reason.select(
        col("sale_id"),
        col("sku"),
        col("store_id"),
        col("channel"),
        col("sale_date"),
        col("quantity"),
        col("unit_price"),
        col("promo_flag"),
        col("event_ts"),
        col("dq_reason"),
        col("_source_file"),
        col("_ingest_ts")
    )

    # MERGE into Silver
    silver_count = silver_final.count()
    if silver_count > 0:
        silver_final.createOrReplaceTempView("silver_staging")
        spark.sql(f"""
            MERGE INTO {SILVER_TABLE} AS t
            USING silver_staging AS s
            ON t.sale_id = s.sale_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f"Batch {batch_id}: Merged {silver_count} rows to Silver")

    quarantine_count = quarantine_final.count()
    if quarantine_count > 0:
        quarantine_final.write.format("delta").mode("append").saveAsTable(QUARANTINE_TABLE)
        print(f"Batch {batch_id}: {quarantine_count} rows to Quarantine")

# ---------- RUN - BATCH MODE ----------
# Same logic as foreachBatch, but without the streaming wrapper that was hanging on Serverless.
# Idempotency still comes from MERGE on sale_id.
bronze_df = spark.table(BRONZE_SALES)
process_batch(bronze_df, 0)

print("=== SILVER ===")
spark.sql(f"SELECT * FROM {SILVER_TABLE}").show(truncate=False)

print("=== QUARANTINE ===")
spark.sql(f"SELECT * FROM {QUARANTINE_TABLE}").show(truncate=False)

print("Silver Batch Completed")

# ---------- VERIFICATION ----------
print("=== 1. IDENTITY CHECK ===")
spark.sql("""
SELECT
  (SELECT COUNT(DISTINCT sale_id) FROM workspace.rp_bronze.sales WHERE sale_id IS NOT NULL) as bronze_distinct,
  (SELECT COUNT(*) FROM workspace.rp_silver.sales) as silver_count,
  (SELECT COUNT(DISTINCT sale_id) FROM workspace.rp_silver.sales_quarantine) as quarantine_distinct
""").show(truncate=False)

print("=== 2. UNIQUENESS CHECK - Must be 0 rows ===")
spark.sql("""
SELECT sale_id, COUNT(*) as c
FROM workspace.rp_silver.sales
GROUP BY sale_id HAVING COUNT(*) > 1
""").show(truncate=False)

print("=== 3. NULL sale_date CHECK - Must be 0 ===")
spark.sql("""
SELECT COUNT(*) as null_sale_date_count
FROM workspace.rp_silver.sales WHERE sale_date IS NULL
""").show(truncate=False)

print("=== 4. TOTALS ===")
spark.sql("""
SELECT COUNT(*) as silver_count, SUM(quantity_clean) as total_units
FROM workspace.rp_silver.sales
""").show(truncate=False)

print("=== 5. QUARANTINE BY REASON - Brief Sec 5.2 Names ===")
spark.sql("""
SELECT dq_reason, COUNT(*) as cnt
FROM workspace.rp_silver.sales_quarantine
GROUP BY dq_reason ORDER BY cnt DESC
""").show(truncate=False)

# COMMAND ----------

# ---------- M2 FINAL PROOF - CONSTRAINTS + HISTORY ----------
print("=== 6. ADD DELTA CONSTRAINTS ===")

try:
    spark.sql("ALTER TABLE workspace.rp_silver.sales ADD CONSTRAINT sale_id_not_null CHECK (sale_id IS NOT NULL)")
    print("sale_id_not_null added")
except Exception as e:
    print("sale_id_not_null already exists / skipped")

try:
    # Brief M2 says CHECK quantity > 0, S3 says quantity < 0 is quarantined.
    # Using >= 0 so both rules agree and a quantity of 0 can stay in Silver.
    spark.sql("ALTER TABLE workspace.rp_silver.sales ADD CONSTRAINT quantity_non_negative CHECK (quantity_clean >= 0)")
    print("quantity_non_negative added")
except Exception as e:
    print("quantity_non_negative already exists / skipped")

try:
    spark.sql("ALTER TABLE workspace.rp_silver.sales ADD CONSTRAINT sale_date_not_null CHECK (sale_date IS NOT NULL)")
    print("sale_date_not_null added")
except Exception as e:
    print("sale_date_not_null already exists / skipped")

print("=== 8. DELTA HISTORY ===")
spark.sql("DESCRIBE HISTORY workspace.rp_silver.sales").show(truncate=False)

print("=== 9. TIME TRAVEL - VERSION AS OF 0 ===")
spark.sql("SELECT COUNT(*) as count_version_0 FROM workspace.rp_silver.sales VERSION AS OF 0").show()

print("=== 10. TIME TRAVEL - CURRENT ===")
spark.sql("SELECT COUNT(*) as count_current FROM workspace.rp_silver.sales").show()