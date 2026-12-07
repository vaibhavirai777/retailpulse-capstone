# M1 - Bronze Ingestion - RetailPulse
# File: m1_bronze_ingestion.py
# M2 se matched: rp_bronze.sales, rp_bronze.stores

from pyspark.sql.functions import current_timestamp, col

CATALOG = "workspace"
OPS_ROOT = "/Volumes/workspace/rp_landing/ops"
LANDING_ROOT = "/Volumes/workspace/rp_landing/raw/landing"

# (landing_folder, bronze_table, format)
DATASETS = {
    "sales": ("sales_daily", "sales", "json"),
    "stores": ("stores", "stores", "csv"),
    "products": ("products", "products", "csv"),
    "sales_history": ("sales_history", "sales_history", "csv"),
    "forecast_runs": ("forecast_runs", "forecast_runs", "csv"),
    "planner_overrides": ("planner_overrides", "planner_overrides", "json"),
}

# --- STEP 0: RESET - Sirf Bronze, Silver ko haath nahi ---
for _, bronze_table_name, _ in DATASETS.values():
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.rp_bronze.{bronze_table_name}")
    dbutils.fs.rm(f"{OPS_ROOT}/chk/bronze_{bronze_table_name}", True)
    dbutils.fs.rm(f"{OPS_ROOT}/schemas/{bronze_table_name}", True)
    print(f"Reset done: {bronze_table_name}")

# --- STEP 1: Ingestion ---
def ingest_dataset(dataset_key: str):
    source_folder, bronze_table_name, source_format = DATASETS[dataset_key]
    source_path = f"{LANDING_ROOT}/{source_folder}"
    bronze_table = f"{CATALOG}.rp_bronze.{bronze_table_name}"
    checkpoint_path = f"{OPS_ROOT}/chk/bronze_{bronze_table_name}"
    schema_path = f"{OPS_ROOT}/schemas/{bronze_table_name}"

    print(f"Ingesting {dataset_key}: {source_path} -> {bronze_table}")

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", source_format)
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    )
    if source_format == "csv":
        reader = reader.option("header", "true")

    stream = reader.load(source_path)
    stream_with_meta = stream.select(
        "*",
        col("_metadata.file_path").alias("_source_file"),
        current_timestamp().alias("_ingest_ts")
    )

    query = (
        stream_with_meta.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(bronze_table)
    )
    query.awaitTermination()
    print(f"Completed: {dataset_key}")

# --- STEP 2: Run All ---
for k in ["sales", "stores", "products", "sales_history", "forecast_runs", "planner_overrides"]:
    ingest_dataset(k)

print("M1 DONE")