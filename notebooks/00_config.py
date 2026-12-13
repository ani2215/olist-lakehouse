# Databricks notebook source
# MAGIC %md
# MAGIC # Config
# MAGIC Shared settings for every notebook. Other notebooks load this with `%run ./00_config`.
# MAGIC
# MAGIC Databricks Free Edition gives you a catalog called `workspace`; change `catalog` if yours differs.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "olist_lakehouse", "Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"  # fully qualified prefix for tables

LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"          # upload CSVs here
CHECKPOINTS = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"  # streaming state

# Transactional files arrive month by month; reference files arrive once.
TRANSACTIONAL = ["orders", "order_items", "payments", "reviews"]
REFERENCE = ["customers", "sellers", "products", "category_translation"]
ENTITY_NAMES = TRANSACTIONAL + REFERENCE

# Make the shared transformation code in ../src importable.
import os, sys
_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if _src not in sys.path:
    sys.path.append(_src)

print(f"Using {FQ} | landing={LANDING}")
