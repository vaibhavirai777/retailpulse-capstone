-- M4 MATCH PROOF: Pipeline output = Notebook output
-- sales_clean is INTERMEDIATE (cleaning only, no dedup)
-- sales is FINAL (S8 dedup: same sale_id -> latest event_ts wins)

-- Final proof: M2 and M4 Final sales must be same
SELECT 'M4_final_sales' AS source, COUNT(*) AS row_count, SUM(quantity) AS total_units
FROM workspace.rp_silver.sales;

-- Intermediate check: sales_clean will be higher because dedup not applied yet
-- This is expected, not an error
SELECT 'M4_sales_clean_intermediate' AS source, COUNT(*) AS row_count, SUM(quantity) AS total_units
FROM workspace.rp_silver.sales_clean;

-- SCD2 Check: total_stores = It should be current_rows 
SELECT COUNT(DISTINCT store_id) AS total_stores,
SUM(CASE WHEN __END_AT IS NULL THEN 1 ELSE 0 END) AS current_rows
FROM workspace.rp_silver.dim_store;

-- M3 CHECK: Dimensions
SELECT 'dim_date' AS table_name, COUNT(*) AS row_count FROM workspace.rp_silver.dim_date
UNION ALL
SELECT 'dim_store' AS table_name, COUNT(*) AS row_count FROM workspace.rp_silver.dim_store
UNION ALL
SELECT 'dim_product' AS table_name, COUNT(*) AS row_count FROM workspace.rp_silver.dim_product;


SELECT COUNT(DISTINCT store_id) AS total_stores,
SUM(CASE WHEN __END_AT IS NULL THEN 1 ELSE 0 END) AS current_rows
FROM workspace.rp_silver.dim_store;
-- REASON: Why total_stores = 28 and current_rows = 28
-- Brief says each store snapshot has 25-28 rows.
-- Day 0 snapshot had 25 stores. By Day 49 and Day 98, new stores opened
-- and 1 store closed, so the last snapshot has 28 stores.
-- In SCD2, each store has exactly 1 current version, so current_rows = 28.
-- Total versions = 32 because 4 stores changed banner / region / format / status,
-- so their old versions + new versions together make 32.
-- Total versions (32) > Current (28) is itself the proof of SCD2.
-- If current_rows were more than 28, SCD2 would be wrong.

-- TEST 1: More than one current row per store = should be 0 rows
SELECT store_id, COUNT(*) AS cnt
FROM workspace.rp_silver.dim_store
WHERE __END_AT IS NULL
GROUP BY store_id
HAVING COUNT(*) > 1;

-- TEST 2: Overlapping ranges = should be 0 rows
SELECT a.store_id, a.__START_AT AS start1, a.__END_AT AS end1,
       b.__START_AT AS start2, b.__END_AT AS end2
FROM workspace.rp_silver.dim_store a
JOIN workspace.rp_silver.dim_store b
  ON a.store_id = b.store_id
 AND a.__START_AT < b.__START_AT
 AND (a.__END_AT IS NULL OR a.__END_AT > b.__START_AT);

 
 -- TEST 3: Gaps = should be 0 rows
SELECT store_id, __END_AT AS prev_end, next_start
FROM (
  SELECT store_id, __END_AT,
         LEAD(__START_AT) OVER (PARTITION BY store_id ORDER BY __START_AT) AS next_start
  FROM workspace.rp_silver.dim_store
)
WHERE __END_AT IS NOT NULL
  AND __END_AT <> next_start;