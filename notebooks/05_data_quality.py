# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Data quality checks
# MAGIC
# MAGIC Runs after every load and writes one row per check to `dq_results`, so you can chart data health over time.
# MAGIC Any **critical** failure stops the job (the notebook raises), which is what you want in production:
# MAGIC bad data should never reach a dashboard quietly.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import uuid
from datetime import datetime, timezone

spark.sql(f"USE {FQ}")
RUN_ID = str(uuid.uuid4())
RUN_AT = datetime.now(timezone.utc)
results = []


def check(name, table, observed, passed, critical=True, detail=""):
    results.append((RUN_ID, RUN_AT, name, table, float(observed), bool(passed), critical, detail))
    flag = "PASS" if passed else ("FAIL" if critical else "WARN")
    print(f"[{flag}] {name} on {table}: {observed} {detail}")


def scalar(sql):
    return spark.sql(sql).first()[0] or 0

# COMMAND ----------

# 1. Every silver table has rows and no duplicate business keys.
from olist_lakehouse.transforms import ENTITIES

for entity, spec in ENTITIES.items():
    t = f"silver_{entity}"
    if not spark.catalog.tableExists(f"{FQ}.{t}"):
        continue
    rows = scalar(f"SELECT count(*) FROM {t}")
    check("has_rows", t, rows, rows > 0)
    keys = ", ".join(spec.keys)
    dups = scalar(f"SELECT count(*) FROM (SELECT {keys} FROM {t} GROUP BY {keys} HAVING count(*) > 1)")
    check("unique_key", t, dups, dups == 0, detail=f"key=({keys})")

# 2. Referential integrity: facts point at existing dimensions.
orphan_items = scalar("""
  SELECT count(*) FROM fact_order_items f LEFT ANTI JOIN dim_seller s USING (seller_id)""")
check("items_have_seller", "fact_order_items", orphan_items, orphan_items == 0)

orphan_products = scalar("""
  SELECT count(*) FROM fact_order_items f LEFT ANTI JOIN dim_product p USING (product_id)""")
check("items_have_product", "fact_order_items", orphan_products, orphan_products == 0)

orphan_customers = scalar("""
  SELECT count(*) FROM fact_orders f LEFT ANTI JOIN dim_customer c USING (customer_id)""")
check("orders_have_customer", "fact_orders", orphan_customers, orphan_customers == 0)

# 3. Reconciliation: payments should match items + freight (vouchers make small gaps normal).
gap_pct = scalar("""
  SELECT round(100 * avg(CASE WHEN abs(payment_total - (items_value + freight_value)) > 1 THEN 1 ELSE 0 END), 2)
  FROM fact_orders WHERE payment_total IS NOT NULL AND items_value IS NOT NULL""")
check("payments_reconcile", "fact_orders", gap_pct, gap_pct <= 5, critical=False,
      detail="% of orders where payment differs from items+freight by > 1")

# 4. Quarantine rate: a sudden jump means a source problem.
if spark.catalog.tableExists(f"{FQ}.silver_quarantine"):
    q = scalar("SELECT count(*) FROM silver_quarantine")
    total = scalar("SELECT count(*) FROM bronze_orders") + scalar("SELECT count(*) FROM bronze_order_items")
    rate = round(100 * q / max(total, 1), 2)
    check("quarantine_rate_pct", "silver_quarantine", rate, rate <= 2, critical=False)

# 5. Freshness: the newest order should be recent relative to the data loaded.
latest = spark.sql("SELECT max(purchase_date) FROM fact_orders").first()[0]
check("has_latest_order_date", "fact_orders", 1 if latest else 0, latest is not None, detail=str(latest))

# COMMAND ----------

schema = ("run_id string, run_at timestamp, check_name string, table_name string, "
          "observed double, passed boolean, critical boolean, detail string")
spark.createDataFrame(results, schema).write.mode("append").saveAsTable(f"{FQ}.dq_results")

display(spark.sql(f"SELECT * FROM dq_results WHERE run_id = '{RUN_ID}' ORDER BY passed, check_name"))

failed = [r for r in results if r[6] and not r[5]]
if failed:
    raise Exception(f"{len(failed)} critical data quality checks failed: {[r[2] for r in failed]}")
print(f"All critical checks passed ({len(results)} checks).")
