-- Delta MERGE upsert for CDC current-state (silver) table.
--
-- This is the SQL twin of streaming_cdc.merge_logic.decide_merge() and of
-- MERGE_SQL in streaming_cdc/spark_pipeline.py. The source view
-- `cdc_latest_per_key` must contain ONE row per entity_id (the newest event
-- in the micro-batch) -- Delta rejects a MERGE where one target row matches
-- multiple source rows.
--
-- The version guard `(s.event_ts, s.sequence) > (t.last_event_ts,
-- t.last_sequence)` is what makes the merge idempotent and out-of-order
-- safe: replayed or stale events simply match no WHEN clause and change
-- nothing. Deletes are soft (tombstones) so a stale update arriving after
-- a delete cannot resurrect the row.

MERGE INTO main.cdc_demo.silver_customers AS t
USING cdc_latest_per_key AS s
ON t.entity_id = s.entity_id
WHEN MATCHED
     AND (s.event_ts, s.sequence) > (t.last_event_ts, t.last_sequence)
     AND s.operation = 'D'
  THEN UPDATE SET
       t.is_deleted    = true,
       t.last_event_ts = s.event_ts,
       t.last_sequence = s.sequence,
       t.last_event_id = s.event_id
WHEN MATCHED
     AND (s.event_ts, s.sequence) > (t.last_event_ts, t.last_sequence)
  THEN UPDATE SET
       t.name          = s.payload.name,
       t.email         = s.payload.email,
       t.city          = s.payload.city,
       t.status        = s.payload.status,
       t.is_deleted    = false,
       t.last_event_ts = s.event_ts,
       t.last_sequence = s.sequence,
       t.last_event_id = s.event_id
WHEN NOT MATCHED AND s.operation = 'D'
  THEN INSERT (entity_id, name, email, city, status, is_deleted,
               last_event_ts, last_sequence, last_event_id)
       VALUES (s.entity_id, NULL, NULL, NULL, NULL, true,
               s.event_ts, s.sequence, s.event_id)
WHEN NOT MATCHED
  THEN INSERT (entity_id, name, email, city, status, is_deleted,
               last_event_ts, last_sequence, last_event_id)
       VALUES (s.entity_id, s.payload.name, s.payload.email,
               s.payload.city, s.payload.status, false,
               s.event_ts, s.sequence, s.event_id);
