"""Databricks / Spark Structured Streaming implementation (cloud template).

HONESTY NOTE
------------
This module is *syntax-checked* locally and in CI, but it is NOT executed
locally: it needs PySpark + Delta Lake, i.e. a Databricks workspace (Free
Edition is enough) or another Spark cluster.  The logic it encodes --
dedup, watermark, latest-per-key, version-guarded MERGE -- is the same logic
unit-tested in pure Python in ``dedup.py`` / ``merge_logic.py`` /
``local_pipeline.py``.  See README "What is tested where".

How it works
------------
1. ``readStream`` from a Delta bronze table (or Auto Loader / Kafka -- the
   source is a parameter, the rest of the pipeline does not care).
2. ``withWatermark("event_ts", "2 minutes")`` + ``dropDuplicates`` bounds
   the dedup state Spark must keep: ids older than the watermark can be
   forgotten, because anything that old arriving again is late anyway.
3. ``foreachBatch`` turns each micro-batch into a normal batch DataFrame so
   we can run a Delta ``MERGE`` -- the standard pattern for CDC upserts,
   because streaming sinks cannot MERGE directly.
4. Inside the batch: collapse to the latest event per key (Delta rejects a
   MERGE where one target row matches several source rows), then MERGE with
   a version guard so stale/out-of-order events cannot move state backwards.
5. ``checkpointLocation`` + the Delta transaction log give exactly-once
   *effect*: if the query restarts and replays a micro-batch, the MERGE is
   idempotent and the table ends up in the same state.

Configuration (table names, checkpoint path, trigger) comes from widgets /
job parameters / environment -- never hard-coded secrets.  On Databricks,
use Unity Catalog tables and a Volume path for checkpoints.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SparkPipelineConfig:
    bronze_table: str = "main.cdc_demo.bronze_customer_events"
    silver_table: str = "main.cdc_demo.silver_customers"
    # Unity Catalog Volume path on Databricks, e.g.
    # /Volumes/main/cdc_demo/checkpoints/customer_cdc
    checkpoint_location: str = "/Volumes/main/cdc_demo/checkpoints/customer_cdc"
    watermark_delay: str = "2 minutes"
    # "availableNow" = process everything available, then stop (good for
    # scheduled jobs / Free Edition).  Use a processingTime trigger such as
    # "1 minute" for a continuously running stream.
    trigger: str = "availableNow"


# The MERGE statement, kept as a string so it can be reviewed (and mirrored
# in sql/merge_upsert.sql) without a Spark session.  {source} is a temp view
# holding one latest-event row per entity_id for the micro-batch.
MERGE_SQL = """
MERGE INTO {target} AS t
USING {source} AS s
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
               s.event_ts, s.sequence, s.event_id)
"""


def _latest_per_key(batch_df):
    """Collapse a micro-batch to the newest event per entity_id.

    A window function ranks events per key by (event_ts, sequence) -- the
    same ordering key as ``ChangeEvent.ordering_key`` in the Python core.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window = Window.partitionBy("entity_id").orderBy(
        F.col("event_ts").desc(), F.col("sequence").desc()
    )
    return (
        batch_df.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )


def _merge_batch(config: SparkPipelineConfig):
    """Build the foreachBatch function (closure over config)."""

    def merge_batch(batch_df, batch_id: int) -> None:
        # foreachBatch may be called with an empty batch; MERGE on empty
        # input is a no-op but creating the view still costs a round-trip.
        if batch_df.isEmpty():
            return
        latest = _latest_per_key(batch_df)
        latest.createOrReplaceTempView("cdc_latest_per_key")
        batch_df.sparkSession.sql(
            MERGE_SQL.format(target=config.silver_table,
                             source="cdc_latest_per_key")
        )

    return merge_batch


def run_stream(spark, config: SparkPipelineConfig | None = None):
    """Start the streaming query and return it (caller decides to await).

    ``spark`` is passed in rather than created here: on Databricks the
    session already exists (``SparkSession.active()`` / the notebook
    ``spark`` variable), and dependency injection keeps this importable --
    and syntax-checkable -- without PySpark installed.
    """
    config = config or SparkPipelineConfig()

    bronze_stream = (
        spark.readStream.format("delta")
        .table(config.bronze_table)
        # Watermark on event time bounds dedup state and defines lateness.
        .withWatermark("event_ts", config.watermark_delay)
        # At-least-once delivery => the same event_id can arrive twice.
        .dropDuplicates(["event_id"])
    )

    writer = (
        bronze_stream.writeStream.foreachBatch(_merge_batch(config))
        .option("checkpointLocation", config.checkpoint_location)
        .outputMode("update")
    )
    if config.trigger == "availableNow":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=config.trigger)
    return writer.start()


def create_silver_table_sql(table: str) -> str:
    """DDL for the silver current-state table (run once, idempotent)."""
    return f"""
CREATE TABLE IF NOT EXISTS {table} (
    entity_id     STRING    NOT NULL,
    name          STRING,
    email         STRING,
    city          STRING,
    status        STRING,
    is_deleted    BOOLEAN   NOT NULL,
    last_event_ts TIMESTAMP NOT NULL,
    last_sequence BIGINT    NOT NULL,
    last_event_id STRING    NOT NULL
) USING DELTA
"""
