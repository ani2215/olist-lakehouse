# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Setup
# MAGIC Creates the schema and the two Unity Catalog volumes. Safe to run more than once.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Olist e-commerce medallion lakehouse'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.landing COMMENT 'Raw CSV drops, one folder per entity'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.checkpoints COMMENT 'Auto Loader and streaming checkpoints'")

for name in ENTITY_NAMES:
    dbutils.fs.mkdirs(f"{LANDING}/{name}")

display(dbutils.fs.ls(LANDING))

# COMMAND ----------

# MAGIC %md
# MAGIC Next: upload the files from `landing_out/` (made by `scripts/split_by_month.py`) into the matching
# MAGIC folders under **Catalog › workspace › olist_lakehouse › landing**. Start with a few months only,
# MAGIC so you can show incremental loads later.
