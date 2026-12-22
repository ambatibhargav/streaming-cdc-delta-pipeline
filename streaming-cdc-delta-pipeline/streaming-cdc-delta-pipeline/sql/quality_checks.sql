-- Data-quality and reconciliation checks for the CDC pipeline.
-- SQL twins of streaming_cdc/quality.py. Each query should return 0 rows /
-- a zero count in a healthy pipeline; schedule them after the MERGE task
-- and alert on any violation.

-- 1. Reconciliation: every entity in bronze must exist in silver
--    (active or tombstoned). Missing rows = lost events.
SELECT b.entity_id
FROM (SELECT DISTINCT entity_id FROM main.cdc_demo.bronze_customer_events) b
LEFT JOIN main.cdc_demo.silver_customers s
  ON s.entity_id = b.entity_id
WHERE s.entity_id IS NULL;

-- 2. No duplicate current-state rows per entity.
SELECT entity_id, COUNT(*) AS row_count
FROM main.cdc_demo.silver_customers
GROUP BY entity_id
HAVING COUNT(*) > 1;

-- 3. Active rows must have a payload (tombstones may have NULLs).
SELECT entity_id
FROM main.cdc_demo.silver_customers
WHERE is_deleted = false
  AND (name IS NULL OR email IS NULL OR status IS NULL);

-- 4. Duplicate delivery rate in bronze (at-least-once is expected;
--    a sudden spike means a producer/retry problem upstream).
SELECT
    COUNT(*)                                   AS bronze_events,
    COUNT(DISTINCT event_id)                   AS distinct_events,
    1.0 - COUNT(DISTINCT event_id) / COUNT(*)  AS duplicate_rate
FROM main.cdc_demo.bronze_customer_events;

-- 5. Freshness: how stale is the newest applied event?
SELECT MAX(last_event_ts) AS newest_applied_event_ts,
       CURRENT_TIMESTAMP() AS checked_at
FROM main.cdc_demo.silver_customers;
