# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: star schema and business marts
# MAGIC
# MAGIC | Table | Grain | Answers |
# MAGIC | --- | --- | --- |
# MAGIC | `dim_customer`, `dim_seller`, `dim_product`, `dim_date` | one row per entity / day | who, what, when |
# MAGIC | `fact_order_items` | one row per item sold | revenue, freight, delivery by seller and product |
# MAGIC | `fact_orders` | one row per order | payments, reviews, lateness per order |
# MAGIC | `mart_seller_sla` | one row per seller | which sellers miss delivery promises |
# MAGIC | `mart_monthly_revenue` | one row per month | where revenue is growing or slowing |
# MAGIC | `mart_category_performance` | one row per category | which categories drive revenue and bad reviews |
# MAGIC
# MAGIC Gold is rebuilt from silver on each run (`CREATE OR REPLACE`), which keeps it simple and always consistent.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

spark.sql(f"USE {FQ}")

# COMMAND ----------

# MAGIC %md ## Dimensions

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE dim_customer AS
SELECT customer_id, customer_unique_id, zip_code_prefix, city, state
FROM silver_customers
""")

spark.sql("""
CREATE OR REPLACE TABLE dim_seller AS
SELECT seller_id, zip_code_prefix, city, state
FROM silver_sellers
""")

spark.sql("""
CREATE OR REPLACE TABLE dim_product AS
SELECT p.product_id,
       coalesce(t.category_name_en, p.category_name_pt, 'unknown') AS category,
       p.photos_qty, p.weight_g, p.length_cm, p.height_cm, p.width_cm
FROM silver_products p
LEFT JOIN silver_category_translation t USING (category_name_pt)
""")

spark.sql("""
CREATE OR REPLACE TABLE dim_date AS
WITH bounds AS (
  SELECT to_date(min(purchase_ts)) AS d0, to_date(max(purchase_ts)) + 60 AS d1 FROM silver_orders
)
SELECT d AS date_key,
       year(d) AS year, quarter(d) AS quarter, month(d) AS month,
       date_format(d, 'yyyy-MM') AS year_month,
       date_format(d, 'EEEE') AS day_name,
       dayofweek(d) IN (1, 7) AS is_weekend
FROM bounds LATERAL VIEW explode(sequence(d0, d1, interval 1 day)) days AS d
""")

# COMMAND ----------

# MAGIC %md ## Facts

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE fact_order_items AS
SELECT i.order_id, i.order_item_id, i.product_id, i.seller_id, o.customer_id,
       to_date(o.purchase_ts)      AS purchase_date,
       o.order_status,
       i.price, i.freight_value,
       i.price + coalesce(i.freight_value, 0) AS item_total,
       o.is_delivered, o.is_late, o.delivery_days,
       i.shipping_limit_ts, o.delivered_carrier_ts,
       o.delivered_carrier_ts > i.shipping_limit_ts AS seller_shipped_late
FROM silver_order_items i
JOIN silver_orders o USING (order_id)
""")

spark.sql("""
CREATE OR REPLACE TABLE fact_orders AS
WITH items AS (
  SELECT order_id, count(*) AS item_count, sum(price) AS items_value, sum(freight_value) AS freight_value
  FROM silver_order_items GROUP BY order_id
), pay AS (
  SELECT order_id, sum(payment_value) AS payment_total,
         max_by(payment_type, payment_value) AS main_payment_type,
         max(payment_installments) AS installments
  FROM silver_payments GROUP BY order_id
), rev AS (
  SELECT order_id, avg(review_score) AS review_score
  FROM silver_reviews GROUP BY order_id
)
SELECT o.order_id, o.customer_id, to_date(o.purchase_ts) AS purchase_date, o.order_status,
       coalesce(items.item_count, 0) AS item_count, items.items_value, items.freight_value,
       pay.payment_total, pay.main_payment_type, pay.installments,
       rev.review_score,
       o.is_delivered, o.is_late, o.delivery_days,
       datediff(to_date(o.estimated_delivery_ts), to_date(o.purchase_ts)) AS promised_days
FROM silver_orders o
LEFT JOIN items USING (order_id)
LEFT JOIN pay   USING (order_id)
LEFT JOIN rev   USING (order_id)
""")

# COMMAND ----------

# MAGIC %md ## Business marts

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE mart_seller_sla AS
WITH per_order AS (
  SELECT f.seller_id, f.order_id,
         max(f.is_late)            AS is_late,
         max(f.seller_shipped_late) AS shipped_late,
         max(f.delivery_days)      AS delivery_days,
         sum(f.item_total)         AS revenue
  FROM fact_order_items f
  WHERE f.is_delivered
  GROUP BY f.seller_id, f.order_id
)
SELECT p.seller_id, s.city, s.state,
       count(*)                                         AS delivered_orders,
       round(sum(p.revenue), 2)                         AS revenue,
       round(avg(CAST(p.is_late AS INT)) * 100, 1)      AS late_delivery_pct,
       round(avg(CAST(p.shipped_late AS INT)) * 100, 1) AS late_handover_pct,
       round(avg(p.delivery_days), 1)                   AS avg_delivery_days,
       round(avg(o.review_score), 2)                    AS avg_review_score
FROM per_order p
JOIN dim_seller s USING (seller_id)
LEFT JOIN fact_orders o USING (order_id)
GROUP BY ALL
HAVING count(*) >= 20   -- ignore sellers with too few orders to judge
""")

spark.sql("""
CREATE OR REPLACE TABLE mart_monthly_revenue AS
WITH m AS (
  SELECT date_format(purchase_date, 'yyyy-MM') AS year_month,
         count(*)                                  AS orders,
         round(sum(payment_total), 2)              AS revenue,
         round(avg(payment_total), 2)              AS avg_order_value,
         round(avg(CAST(is_late AS INT)) * 100, 1) AS late_delivery_pct,
         round(avg(review_score), 2)               AS avg_review_score
  FROM fact_orders
  WHERE order_status NOT IN ('canceled', 'unavailable')
  GROUP BY 1
)
SELECT *,
       round((revenue / lag(revenue) OVER (ORDER BY year_month) - 1) * 100, 1) AS revenue_mom_pct
FROM m
""")

spark.sql("""
CREATE OR REPLACE TABLE mart_category_performance AS
SELECT p.category,
       count(DISTINCT f.order_id)                   AS orders,
       round(sum(f.item_total), 2)                  AS revenue,
       round(avg(CAST(f.is_late AS INT)) * 100, 1)  AS late_delivery_pct,
       round(avg(o.review_score), 2)                AS avg_review_score
FROM fact_order_items f
JOIN dim_product p USING (product_id)
LEFT JOIN fact_orders o USING (order_id)
GROUP BY p.category
""")

# COMMAND ----------

for t in ["dim_customer", "dim_seller", "dim_product", "dim_date", "fact_order_items", "fact_orders",
          "mart_seller_sla", "mart_monthly_revenue", "mart_category_performance"]:
    print(f"{t:28s} {spark.table(t).count():>10,} rows")

# COMMAND ----------

# MAGIC %md ## Quick look: the 10 sellers that miss delivery promises most

# COMMAND ----------

display(spark.sql("""
SELECT seller_id, state, delivered_orders, revenue, late_delivery_pct, avg_review_score
FROM mart_seller_sla
ORDER BY late_delivery_pct DESC, delivered_orders DESC
LIMIT 10
"""))
