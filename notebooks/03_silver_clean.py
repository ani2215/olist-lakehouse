# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: clean, validate and upsert
# MAGIC
# MAGIC For each entity, new bronze rows are read incrementally (a Delta stream with `availableNow`) and each
# MAGIC micro-batch is:
# MAGIC 1. **typed and cleaned** (timestamps, numbers, trimmed text, derived delivery fields for orders),
# MAGIC 2. **validated** against named rules; failing rows go to `silver_quarantine` with the rules they broke,
# MAGIC 3. **de-duplicated** on the business key, keeping the latest ingested version,
# MAGIC 4. **MERGEd** into the silver table, so reruns and re-sent files never create duplicates.
# MAGIC
# MAGIC The logic lives in `src/olist_lakehouse/transforms.py` so it is unit tested outside Databricks.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from delta.tables import DeltaTable
from olist_lakehouse.transforms import ENTITIES, transform_batch

QUARANTINE = f"{FQ}.silver_quarantine"


def upsert(batch_df, batch_id, spec, target):
    session = batch_df.sparkSession
    clean, bad = transform_batch(batch_df, spec)

    if bad.take(1):
        bad.write.mode("append").option("mergeSchema", "true").saveAsTable(QUARANTINE)

    if not session.catalog.tableExists(target):
        clean.write.saveAsTable(target)
        return

    condition = " AND ".join(f"t.{k} = s.{k}" for k in spec.keys)
    (
        DeltaTable.forName(session, target).alias("t")
        .merge(clean.alias("s"), condition)
        .whenMatchedUpdateAll(condition="s._ingested_at >= t._ingested_at")
        .whenNotMatchedInsertAll()
        .execute()
    )


def build_silver(entity: str):
    spec = ENTITIES[entity]
    source = f"{FQ}.bronze_{entity}"
    target = f"{FQ}.silver_{entity}"
    query = (
        spark.readStream.table(source)
        .writeStream.foreachBatch(lambda df, bid: upsert(df, bid, spec, target))
        .option("checkpointLocation", f"{CHECKPOINTS}/silver/{entity}")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return target


for entity in ENTITY_NAMES:
    if not spark.catalog.tableExists(f"{FQ}.bronze_{entity}"):
        print(f"skip {entity}: bronze table missing")
        continue
    t = build_silver(entity)
    print(f"{t}: {spark.table(t).count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## What got quarantined, and why
# MAGIC Read this table before an interview: being able to explain the rejected rows is a strong talking point.

# COMMAND ----------

if spark.catalog.tableExists(QUARANTINE):
    display(spark.sql(f"""
               SELECT entity, rule, count(*) AS rows
        FROM (SELECT entity, explode(failed_rules) AS rule FROM {QUARANTINE})
        GROUP BY entity, rule
        ORDER BY rows DESC
    """))
else:
    print("No rows quarantined yet.")
