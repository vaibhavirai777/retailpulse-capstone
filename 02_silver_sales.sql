-- Databricks notebook source
-- MAGIC %python
-- MAGIC # ============================================================
-- MAGIC # RetailPulse | M2 - Silver Sales
-- MAGIC # Owner: Engineer A | Reviewer: Engineer B
-- MAGIC # Goal: Bronze -> 1 trusted row per sale_id
-- MAGIC # Rules Applied: S1 to S8 (Section 5.2 of Brief)
-- MAGIC # Source: workspace.rp_bronze.sales
-- MAGIC # Target: workspace.rp_silver.sales + workspace.rp_silver.sales_quarantine
-- MAGIC # ============================================================

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # M2 - Silver Sales | RetailPulse
-- MAGIC # Owner: Engineer A
-- MAGIC # Goal: Bronze -> 1 trusted row per sale_id
-- MAGIC
-- MAGIC from pyspark.sql import functions as F
-- MAGIC from pyspark.sql.window import Window

-- COMMAND ----------

-- Step 0 - Create Silver + Quarantine Tables
CREATE SCHEMA IF NOT EXISTS workspace.rp_silver;

CREATE TABLE IF NOT EXISTS workspace.rp_silver.sales (
  sale_id STRING,
  store_id STRING,
  product_id STRING,
  sale_date DATE,
  qty INT,
  amount DOUBLE,
  ingestion_ts TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS workspace.rp_silver.sales_quarantine (
  sale_id STRING,
  store_id STRING,
  product_id STRING,
  sale_date STRING,
  qty STRING,
  amount STRING,
  ingestion_ts TIMESTAMP,
  quarantine_reason STRING
) USING DELTA;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC from pyspark.sql.window import Window
-- MAGIC from delta.tables import DeltaTable
-- MAGIC
-- MAGIC # Clean existing tables - Drop Quarantine to recreate with correct schema
-- MAGIC spark.sql("TRUNCATE TABLE workspace.rp_silver.sales")
-- MAGIC spark.sql("DROP TABLE IF EXISTS workspace.rp_silver.sales_quarantine")
-- MAGIC print("cleaned")
-- MAGIC
-- MAGIC df = spark.table("workspace.rp_bronze.sales")
-- MAGIC print("Bronze count:", df.count())
-- MAGIC
-- MAGIC if "promo_flag" not in df.columns:
-- MAGIC     df = df.withColumn("promo_flag", F.lit(None))
-- MAGIC if "channel" not in df.columns:
-- MAGIC     df = df.withColumn("channel", F.lit(None))
-- MAGIC
-- MAGIC # S8 - Deduplication on sale_id, keep latest event_ts
-- MAGIC w = Window.partitionBy("sale_id").orderBy(F.col("event_ts").desc())
-- MAGIC deduped = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
-- MAGIC
-- MAGIC # S5, S6, S7 - Cleaning and Type Casting
-- MAGIC cleaned = deduped.withColumn("sku_clean", F.upper(F.trim(F.col("sku")))) \
-- MAGIC     .withColumn("sale_date_parsed", F.coalesce(
-- MAGIC         F.expr("try_to_timestamp(sale_date, 'yyyy-MM-dd')").cast("date"),
-- MAGIC         F.expr("try_to_timestamp(sale_date, 'dd/MM/yyyy')").cast("date")
-- MAGIC     )) \
-- MAGIC     .withColumn("qty_cast", F.expr("try_cast(quantity AS INT)")) \
-- MAGIC     .withColumn("price_cast", F.expr("try_cast(unit_price AS DOUBLE)"))
-- MAGIC
-- MAGIC # Quarantine - Bad Records
-- MAGIC bad = cleaned.filter("sale_id IS NULL OR store_id IS NULL OR sku_clean IS NULL OR qty_cast IS NULL OR price_cast IS NULL OR sale_date_parsed IS NULL OR qty_cast < 0") \
-- MAGIC     .withColumn("dq_reason", F.when(F.col("sale_id").isNull() | F.col("store_id").isNull() | F.col("sku_clean").isNull(), "NULL_KEY")
-- MAGIC         .when(F.col("qty_cast") < 0, "NEGATIVE_QTY")
-- MAGIC         .otherwise("BAD_CAST_OR_DATE")) \
-- MAGIC     .select("sale_id", "store_id", "sku_clean", F.col("sale_date").alias("sale_date_raw"), "dq_reason", "_source_file", F.current_timestamp().alias("_quarantine_ts"))
-- MAGIC
-- MAGIC # Silver - Good Records
-- MAGIC good = cleaned.filter("sale_id IS NOT NULL AND store_id IS NOT NULL AND sku_clean IS NOT NULL AND qty_cast IS NOT NULL AND price_cast IS NOT NULL AND sale_date_parsed IS NOT NULL AND qty_cast >= 0") \
-- MAGIC     .select("sale_id", "store_id", F.col("sku_clean").alias("sku"), F.col("sale_date_parsed").alias("sale_date"), F.col("qty_cast").alias("quantity"), F.col("price_cast").alias("unit_price"), F.round(F.col("qty_cast") * F.col("price_cast"), 2).alias("revenue"), F.col("promo_flag").cast("string").alias("promo_flag"), F.col("channel").cast("string").alias("channel"), "event_ts", "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_processed_ts"))
-- MAGIC
-- MAGIC print("Good count:", good.count())
-- MAGIC print("Bad count:", bad.count())
-- MAGIC
-- MAGIC # MERGE into Silver
-- MAGIC good.createOrReplaceTempView("good_staged")
-- MAGIC
-- MAGIC spark.sql("""
-- MAGIC MERGE INTO workspace.rp_silver.sales AS target
-- MAGIC USING good_staged AS source
-- MAGIC ON target.sale_id = source.sale_id
-- MAGIC WHEN MATCHED AND source.event_ts > target.event_ts THEN UPDATE SET *
-- MAGIC WHEN NOT MATCHED THEN INSERT *
-- MAGIC """)
-- MAGIC
-- MAGIC if bad.count() > 0:
-- MAGIC     bad.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.rp_silver.sales_quarantine")
-- MAGIC
-- MAGIC print("DONE")
-- MAGIC print("Silver:", spark.table("workspace.rp_silver.sales").count())
-- MAGIC print("Quarantine:", spark.table("workspace.rp_silver.sales_quarantine").count())

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql("SELECT sale_id, sku, quantity, unit_price, revenue FROM workspace.rp_silver.sales LIMIT 5").show()

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC silver = spark.table("workspace.rp_silver.sales")
-- MAGIC
-- MAGIC # GOLD 1 - sales_daily : Daily total per Store
-- MAGIC sales_daily = silver.groupBy("sale_date", "store_id") \
-- MAGIC     .agg(
-- MAGIC         F.sum("quantity").alias("total_qty"),
-- MAGIC         F.round(F.sum("revenue"), 2).alias("total_revenue"),
-- MAGIC         F.count("sale_id").alias("txn_count")
-- MAGIC     ).withColumn("_gold_processed_ts", F.current_timestamp())
-- MAGIC
-- MAGIC sales_daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.rp_gold.sales_daily")
-- MAGIC
-- MAGIC # GOLD 2 - top_skus : Top Selling SKUs by Revenue
-- MAGIC top_skus = silver.groupBy("sku") \
-- MAGIC     .agg(
-- MAGIC         F.sum("quantity").alias("total_qty"),
-- MAGIC         F.round(F.sum("revenue"), 2).alias("total_revenue"),
-- MAGIC         F.count("sale_id").alias("txn_count")
-- MAGIC     ).orderBy(F.col("total_revenue").desc()).limit(20) \
-- MAGIC     .withColumn("_gold_processed_ts", F.current_timestamp())
-- MAGIC
-- MAGIC top_skus.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.rp_gold.top_skus")
-- MAGIC
-- MAGIC print("GOLD DONE")
-- MAGIC print("sales_daily:", spark.table("workspace.rp_gold.sales_daily").count())
-- MAGIC print("top_skus:", spark.table("workspace.rp_gold.top_skus").count())
-- MAGIC sales_daily.show(5)
-- MAGIC top_skus.show(5)

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Cell 6 - M2 Validation / DQ Checks
-- MAGIC
-- MAGIC print("=== M2 COUNTS ===")
-- MAGIC print("Bronze:", spark.table("workspace.rp_bronze.sales").count())
-- MAGIC print("Silver:", spark.table("workspace.rp_silver.sales").count())
-- MAGIC print("Quarantine:", spark.table("workspace.rp_silver.sales_quarantine").count())
-- MAGIC
-- MAGIC print("\n=== S2 - Null Keys (Should be 0) ===")
-- MAGIC spark.sql("SELECT COUNT(*) as null_keys FROM workspace.rp_silver.sales WHERE sale_id IS NULL OR store_id IS NULL OR sku IS NULL").show()
-- MAGIC
-- MAGIC print("=== S3 - Negative Qty (Should be 0) ===")
-- MAGIC spark.sql("SELECT COUNT(*) as neg_qty FROM workspace.rp_silver.sales WHERE quantity < 0").show()
-- MAGIC
-- MAGIC print("=== S8 - Duplicate sale_id (Should be 0) ===")
-- MAGIC spark.sql("SELECT COUNT(*) as dup FROM (SELECT sale_id, COUNT(*) c FROM workspace.rp_silver.sales GROUP BY sale_id HAVING c > 1)").show()
-- MAGIC
-- MAGIC print("=== Quarantine Reasons ===")
-- MAGIC spark.sql("SELECT dq_reason, COUNT(*) as cnt FROM workspace.rp_silver.sales_quarantine GROUP BY dq_reason").show()
-- MAGIC
-- MAGIC print("=== S5 - SKU Sample (Should be in UPPER case) ===")
-- MAGIC spark.sql("SELECT DISTINCT sku FROM workspace.rp_silver.sales LIMIT 5").show()
-- MAGIC
-- MAGIC print("=== Silver Sample ===")
-- MAGIC spark.sql("SELECT sale_id, store_id, sku, sale_date, quantity, unit_price, revenue FROM workspace.rp_silver.sales LIMIT 5").show()

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Revenue ko 2 decimal tak round karo
-- MAGIC spark.sql("UPDATE workspace.rp_silver.sales SET revenue = ROUND(revenue, 2)")
-- MAGIC print("Fixed!")
-- MAGIC
-- MAGIC # Check kar lo
-- MAGIC spark.sql("SELECT sale_id, store_id, sku, sale_date, quantity, revenue FROM workspace.rp_silver.sales LIMIT 5").show()

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Step 2 - Test Run - Clean 1 Batch Manually
-- MAGIC df_test = spark.table("workspace.rp_bronze.sales").limit(100)
-- MAGIC clean_batch(df_test, 0)

-- COMMAND ----------

-- Step 5 - Reset - Clear Tables For Re-run
DELETE FROM workspace.rp_silver.sales;
DELETE FROM workspace.rp_silver.sales_quarantine;

-- COMMAND ----------

-- Step 6 - Final Check - Silver vs Quarantine Count
SELECT 'silver' AS t, COUNT(*) AS cnt FROM workspace.rp_silver.sales
UNION ALL
SELECT 'quarantine' AS t, COUNT(*) AS cnt FROM workspace.rp_silver.sales_quarantine;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC print("SILVER SALES:")
-- MAGIC print(spark.table("workspace.rp_silver.sales").columns)
-- MAGIC spark.table("workspace.rp_silver.sales").printSchema()
-- MAGIC print("QUARANTINE:")
-- MAGIC print(spark.table("workspace.rp_silver.sales_quarantine").columns)

-- COMMAND ----------

-- MAGIC %python
-- MAGIC print("Silver count:", spark.table("workspace.rp_silver.sales").count())
-- MAGIC print("Quarantine count:", spark.table("workspace.rp_silver.sales_quarantine").count())

-- COMMAND ----------

-- MAGIC %python
-- MAGIC print("Bronze count:", spark.table("workspace.rp_bronze.sales").count())
-- MAGIC print("Silver count:", spark.table("workspace.rp_silver.sales").count())

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql("TRUNCATE TABLE workspace.rp_silver.sales")
-- MAGIC spark.sql("TRUNCATE TABLE workspace.rp_silver.sales_quarantine")
-- MAGIC print("cleaned")

-- COMMAND ----------

-- M2 Proof: Time Travel / History
DESCRIBE HISTORY workspace.rp_silver.sales;
SELECT * FROM workspace.rp_silver.sales VERSION AS OF 0 LIMIT 5;

-- COMMAND ----------

DESCRIBE HISTORY workspace.rp_silver.sales;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # ============================================================
-- MAGIC # FINAL - M2 Done-When Checks | Reconciliation & Quality Proof
-- MAGIC # Purpose: Brief ke Section M2 - "Done when" ko prove karna
-- MAGIC # Checks:
-- MAGIC #   1. Identity: bronze distinct sale_id = silver + quarantine distinct
-- MAGIC #   2. Uniqueness: silver me 1 sale_id = 1 row (0 duplicate)
-- MAGIC #   3. No NULL sale_date in silver
-- MAGIC #   4. Idempotency: Dobara run pe counts same
-- MAGIC # ============================================================
-- MAGIC
-- MAGIC # 1. IDENTITY CHECK
-- MAGIC print("=== 1. IDENTITY CHECK ===")
-- MAGIC spark.sql("""
-- MAGIC SELECT
-- MAGIC   (SELECT COUNT(DISTINCT sale_id) FROM workspace.rp_bronze.sales) AS bronze_distinct,
-- MAGIC   (SELECT COUNT(*) FROM workspace.rp_silver.sales) AS silver_rows,
-- MAGIC   (SELECT COUNT(DISTINCT sale_id) FROM workspace.rp_silver.sales_quarantine) AS quarantine_distinct,
-- MAGIC   (SELECT COUNT(*) FROM workspace.rp_silver.sales) +
-- MAGIC   (SELECT COUNT(DISTINCT sale_id) FROM workspace.rp_silver.sales_quarantine) AS silver_plus_quarantine
-- MAGIC """).show()
-- MAGIC
-- MAGIC # 2. UNIQUENESS TEST - 0 rows aana chahiye
-- MAGIC print("=== 2. UNIQUENESS TEST (0 rows = PASS) ===")
-- MAGIC spark.sql("""
-- MAGIC SELECT sale_id, COUNT(*) AS cnt
-- MAGIC FROM workspace.rp_silver.sales
-- MAGIC GROUP BY sale_id
-- MAGIC HAVING COUNT(*) > 1
-- MAGIC """).show()
-- MAGIC
-- MAGIC # 3. NO NULL sale_date - 0 aana chahiye
-- MAGIC print("=== 3. NULL sale_date CHECK (0 = PASS) ===")
-- MAGIC spark.sql("""
-- MAGIC SELECT COUNT(*) AS null_sale_date_count
-- MAGIC FROM workspace.rp_silver.sales
-- MAGIC WHERE sale_date IS NULL
-- MAGIC """).show()
-- MAGIC
-- MAGIC # 4. FINAL COUNTS + TOTAL UNITS
-- MAGIC print("=== 4. FINAL COUNTS ===")
-- MAGIC spark.sql("""
-- MAGIC SELECT 'silver' AS layer, COUNT(*) AS rows, SUM(quantity) AS total_units FROM workspace.rp_silver.sales
-- MAGIC UNION ALL
-- MAGIC SELECT 'quarantine' AS layer, COUNT(*) AS rows, NULL AS total_units FROM workspace.rp_silver.sales_quarantine
-- MAGIC """).show()