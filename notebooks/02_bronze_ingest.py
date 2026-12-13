# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: incremental ingestion with Auto Loader
# MAGIC
# MAGIC * Reads every **new** CSV in each landing folder; files already loaded are skipped (tracked in the checkpoint).
# MAGIC * Keeps every column as a string. Bronze is a faithful copy of the source; typing happens in silver.
# MAGIC * Adds lineage columns: `_source_file` and `_ingested_at`.
# MAGIC * `trigger(availableNow=True)` processes what is there and stops, so it runs as a batch job on serverless.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F


def ingest(entity: str):
    source = f"{LANDING}/{entity}"
    target = f"{FQ}.bronze_{entity}"
    chk = f"{CHECKPOINTS}/bronze/{entity}"

    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{chk}/_schema")
        .option("cloudFiles.inferColumnTypes", "false")   # everything as string in bronze
        .option("cloudFiles.schemaEvolutionMode", "rescue")  # unexpected columns -> _rescued_data
        .option("header", "true")
        .option("multiLine", "true")   # review comments contain line breaks
        .option("escape", '"')
        .load(source)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    query = (
        stream.writeStream.option("checkpointLocation", chk)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    return target


results = []
for entity in ENTITY_NAMES:
    if not dbutils.fs.ls(f"{LANDING}/{entity}"):
        print(f"skip {entity}: no files yet")
        continue
    table = ingest(entity)
    rows = spark.table(table).count()
    files = spark.table(table).select("_source_file").distinct().count()
    results.append((entity, table, files, rows))
    print(f"{table}: {rows:,} rows from {files} files")

display(spark.createDataFrame(results, "entity string, table string, files long, rows long"))
