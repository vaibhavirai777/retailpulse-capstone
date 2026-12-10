# Notebooks vs Pipelines - M4

## What I did in Notebooks (M1, M2, M3)

In M1, M2 and M3 I used notebooks for exploration and building logic step by step.

* M1: I explored raw files, checked schemas, and tested COPY INTO vs Auto Loader.
* M2: I built bronze and silver tables for sales, forecast and overrides, and tested expectations.
* M3: I built dimensions - dim_store as SCD2, dim_product as Type 1, and fact with correct grain.

Notebooks were good for:
* Trying code quickly and seeing output immediately
* Checking data quality, looking at bad rows
* Testing one expectation at a time

Problem with notebooks:
* If I run cells in wrong order, results change
* No automatic retry or lineage
* Someone else cannot tell which notebook is the final version
* No built-in data quality gate for production

## What I did in Pipelines (M4)

In M4 I moved the same logic into 2 pipeline files:

* `pipelines/sales_flow.py` - bronze and silver sales + quarantine
* `pipelines/forecast_flow.py` - bronze and silver forecast + overrides + dim_store + dim_product

Pipelines are good for:
* Declarative - I define tables and expectations, Databricks decides order
* Automatic dependency - silver waits for bronze, no manual run order
* Data quality built-in - `expect`, `expect_or_drop`, `expect_or_fail` stop bad data
* Quarantine - bad rows go to quarantine table, good rows continue
* Reproducible - same code always gives same tables, in triggered mode or continuous mode

## Key Differences

| Topic | Notebooks | Pipelines |
| --- | --- | --- |
| Run order | Manual, I decide cell order | Automatic, based on dependencies |
| Data quality | I check manually after run | Expectations run on every run |
| Bad rows | Mixed in output unless I filter | Separated to quarantine table |
| Re-run | I must remember what to re-run | Full refresh or incremental, pipeline handles it |
| Production | Good for exploration | Good for scheduled, reliable loads |

## My Decision

* Use notebooks for exploration, testing new rules, and debugging.
* Use pipelines for final bronze to silver to gold flow that must run every time correctly.
* M4 proves this: same rules from M2/M3 notebooks now run as pipeline, and output tables must match M2/M3 tables.

## Lesson Learned

Notebooks answer: "Does this logic work?"
Pipelines answer: "Will this logic work every time, for every new file, with bad data handled?"

## Why I Picked Auto CDC From Snapshot (Not CDC Flow) For dim_store

* Brief asked me to evaluate two APIs: `dp.create_auto_cdc_from_snapshot_flow` and `dp.create_auto_cdc_flow` for SCD Type 2 dim_store.
* I picked `create_auto_cdc_from_snapshot_flow`.
* Why: My source is 3 full store snapshots (days 0, 49, 98), not a CDC change-log feed. There is no stream with INSERT / UPDATE / DELETE operations to feed into `create_auto_cdc_flow`.
* `create_auto_cdc_from_snapshot_flow` compares each new snapshot with previous one and infers inserts, updates and deletes itself. Keys: `store_id`, tracked attributes: banner, region, format, status, valid_from / valid_to / is_current maintained as SCD2.
* If a real CDC feed comes in future, I will switch to `create_auto_cdc_flow` with keys + sequence column, because then I will not need to compare full snapshots.