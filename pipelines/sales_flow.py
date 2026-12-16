# M4 - sales_flow.py 
# M2 notebook logic now in pipeline

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import Window

# get path from config, do not hardcode
CATALOG = spark.conf.get("catalog")
LANDING_PATH = spark.conf.get("landing_path")

# 1. BRONZE TABLE
@dp.table(name="sales_bronze")
def bronze_sales():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{LANDING_PATH}/../ops/schemas/sales")
        .load(f"{LANDING_PATH}/sales_daily")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
    )

# 2a. SILVER CLEAN - streaming table (cleaning only, no dedup here)
@dp.expect_or_drop("null_key", "store_id IS NOT NULL AND sku IS NOT NULL")
@dp.expect_or_drop("negative_qty", "quantity >= 0")
@dp.expect("valid_sale", "sale_id IS NOT NULL")
@dp.table(name="sales_clean")
def silver_sales_clean():
    return (
        dp.read_stream("sales_bronze")
        # S5 - clean sku
        .withColumn("sku", F.upper(F.trim(F.col("sku"))))
        # S6 - safely cast quantity
        .withColumn("quantity", F.expr("try_cast(quantity AS INT)"))
        # S7 - sale_date in 2 formats
        .withColumn("sale_date", F.coalesce(
            F.expr("try_to_timestamp(sale_date, 'yyyy-MM-dd')").cast("date"),
            F.expr("try_to_timestamp(sale_date, 'dd/MM/yyyy')").cast("date")
        ))
    )

# 2b. SILVER FINAL - S8 Dedup: same sale_id -> latest event_ts wins
@dp.materialized_view(name="sales")
def silver_sales_final():
    df = dp.read("sales_clean")
    w = Window.partitionBy("sale_id").orderBy(F.col("event_ts").desc())
    return (
        df.withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .drop("rn")
    )

# 3. QUARANTINE TABLE - inverse of rules + ORPHAN_STORE
@dp.table(name="sales_quarantine")
def sales_quarantine():
    bronze = dp.read_stream("sales_bronze")
    # S4 - store list from dim_store
    valid_stores = dp.read("dim_store").select("store_id").distinct()

    # S2, S3
    bad_keys = bronze.filter("store_id IS NULL OR sku IS NULL OR quantity < 0")

    # S4 - store_id not in any snapshot
    orphan = (
        bronze.filter("store_id IS NOT NULL")
        .join(valid_stores, on="store_id", how="left_anti")
    )

    bad_keys = bad_keys.withColumn("dq_reason",
        F.when(F.col("store_id").isNull() | F.col("sku").isNull(), "NULL_KEY")
        .when(F.col("quantity") < 0, "NEGATIVE_QTY")
        .otherwise("OTHER")
    )
    orphan = orphan.withColumn("dq_reason", F.lit("ORPHAN_STORE"))

    return bad_keys.unionByName(orphan, allowMissingColumns=True)

# 4. DIM_DATE - 4-5-4 Fiscal Calendar FY2025 + FY2026
# FY2025 starts 2025-02-02, FY2026 starts 2026-02-01, 52 weeks each, Sunday to Saturday
@dp.table(name="dim_date")
def dim_date():
    dates = spark.range(0, 728).select(
        F.expr("date_add(to_date('2025-02-02'), CAST(id AS INT))").alias("date")
    )
    df = dates.withColumn("fiscal_year",
        F.when(F.col("date") < "2026-02-01", 2025).otherwise(2026)
    ).withColumn("fy_start",
        F.when(F.col("fiscal_year") == 2025, F.to_date(F.lit("2025-02-02")))
        .otherwise(F.to_date(F.lit("2026-02-01")))
    )
    df = df.withColumn("fiscal_week",
        (F.datediff(F.col("date"), F.col("fy_start")) / 7).cast("int") + 1
    )
    df = df.withColumn("fiscal_quarter", ((F.col("fiscal_week") - 1) / 13).cast("int") + 1)
    df = df.withColumn("week_in_quarter", ((F.col("fiscal_week") - 1) % 13) + 1)
    df = df.withColumn("fiscal_period",
        F.when(F.col("week_in_quarter") <= 4, (F.col("fiscal_quarter") - 1) * 3 + 1)
        .when(F.col("week_in_quarter") <= 9, (F.col("fiscal_quarter") - 1) * 3 + 2)
        .otherwise((F.col("fiscal_quarter") - 1) * 3 + 3)
    )
    return df.select(
        "date",
        F.col("fiscal_year").alias("fy"),
        "fiscal_week",
        "fiscal_quarter",
        "fiscal_period",
        F.date_format("date", "EEEE").alias("day_name")
    )