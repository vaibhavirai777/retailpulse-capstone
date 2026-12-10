-- M4: Expectation metrics from pipeline event log
-- Source: system.lakeflow_pipeline_events_preview.pipeline_events
-- Pipeline: retail_pipeline_m4

CREATE OR REPLACE TABLE workspace.rp_silver.pipeline_expectation_metrics AS
WITH base AS (
  SELECT
    event_time,
    CAST(details:flow_progress:data_quality:expectations AS STRING) AS exps_str
  FROM system.lakeflow_pipeline_events_preview.pipeline_events
  WHERE origin.pipeline_name = 'retail_pipeline_m4'
    AND event_type = 'flow_progress'
    AND CAST(details AS STRING) LIKE '%data_quality%'
)
SELECT
  event_time,
  exp.dataset AS dataset,
  exp.name AS expectation_name,
  CAST(exp.passed_records AS BIGINT) AS passed_records,
  CAST(exp.failed_records AS BIGINT) AS failed_records,
  CAST(exp.dropped_records AS BIGINT) AS dropped_records
FROM base
LATERAL VIEW EXPLODE(
  FROM_JSON(
    exps_str,
    'ARRAY<STRUCT<dataset:STRING, name:STRING, passed_records:STRING, failed_records:STRING, dropped_records:STRING>>'
  )
) t AS exp;