# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming CDC -> Delta (Databricks)
# MAGIC
# MAGIC Synthetic-data demo: bronze CDC events -> silver current-state table via
# MAGIC Structured Streaming (`readStream` + watermark + dedup + `foreachBatch`
# MAGIC MERGE). Import this file into a Databricks workspace (Free Edition is
# MAGIC enough) or sync it with Git Folders, set the widgets, and run.
# MAGIC
# MAGIC **Template status:** this notebook is syntax-checked in CI but only
# MAGIC *executes* on Databricks. The merge/dedup/watermark logic it uses is
# MAGIC unit-tested locally in pure Python (see `src/streaming_cdc/`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parameters (widgets = job parameters, no hard-coded secrets)

# COMMAND ----------

dbutils.widgets.text("mode", "merge")  # merge | quality | seed_bronze
dbutils.widgets.text("bronze_table", "main.cdc_demo.bronze_customer_events")
dbutils.widgets.text("silver_table", "main.cdc_demo.silver_customers")
dbutils.widgets.text(
    "checkpoint_location", "/Volumes/main/cdc_demo/checkpoints/customer_cdc"
)
dbutils.widgets.text("watermark_delay", "2 minutes")
dbutils.widgets.text("trigger", "availableNow")

mode = dbutils.widgets.get("mode")
bronze_table = dbutils.widgets.get("bronze_table")
silver_table = dbutils.widgets.get("silver_table")
checkpoint_location = dbutils.widgets.get("checkpoint_location")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. (Optional) Seed bronze with synthetic events
# MAGIC Run once with `mode=seed_bronze` to create demo data, or land real CDC
# MAGIC events into bronze with Auto Loader / ADF CDC / Kafka instead.

# COMMAND ----------

if mode == "seed_bronze":
    # In a Git Folder checkout the package is importable from ../src;
    # adjust sys.path if you imported this notebook standalone.
    import sys

    sys.path.insert(0, "../src")
    from streaming_cdc.generator import generate_events

    rows = [event.to_dict() for event in generate_events()]
    bronze_df = spark.createDataFrame(rows)  # noqa: F821 - provided by Databricks
    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(bronze_table)
    )
    print(f"Seeded {len(rows)} synthetic events into {bronze_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create silver (if needed) and run the streaming MERGE

# COMMAND ----------

if mode == "merge":
    import sys

    sys.path.insert(0, "../src")
    from streaming_cdc.spark_pipeline import (
        SparkPipelineConfig,
        create_silver_table_sql,
        run_stream,
    )

    spark.sql(create_silver_table_sql(silver_table))  # noqa: F821
    config = SparkPipelineConfig(
        bronze_table=bronze_table,
        silver_table=silver_table,
        checkpoint_location=checkpoint_location,
        watermark_delay=dbutils.widgets.get("watermark_delay"),
        trigger=dbutils.widgets.get("trigger"),
    )
    query = run_stream(spark, config)  # noqa: F821
    # availableNow drains the source then terminates; awaitTermination makes
    # the job fail loudly if the stream fails, instead of "succeeding".
    query.awaitTermination()
    print("CDC merge stream finished. Silver preview:")
    display(spark.table(silver_table).orderBy("entity_id"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Quality + reconciliation gate (`mode=quality`)
# MAGIC Fails the task (raise) if source and silver disagree, so the job alerts
# MAGIC instead of publishing quietly-wrong data. SQL twins: `sql/quality_checks.sql`.

# COMMAND ----------

if mode == "quality":
    missing = spark.sql(  # noqa: F821
        f"""
        SELECT COUNT(*) AS missing_entities
        FROM (SELECT DISTINCT entity_id FROM {bronze_table}) b
        LEFT JOIN {silver_table} s ON s.entity_id = b.entity_id
        WHERE s.entity_id IS NULL
        """
    ).collect()[0]["missing_entities"]
    duplicates = spark.sql(  # noqa: F821
        f"""
        SELECT COUNT(*) AS duplicated_entities FROM (
            SELECT entity_id FROM {silver_table}
            GROUP BY entity_id HAVING COUNT(*) > 1
        )
        """
    ).collect()[0]["duplicated_entities"]
    print(f"missing_entities={missing} duplicated_entities={duplicates}")
    if missing or duplicates:
        raise RuntimeError(
            f"Reconciliation failed: missing={missing}, duplicates={duplicates}"
        )
    print("Reconciliation passed.")
