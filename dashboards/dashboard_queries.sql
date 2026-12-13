-- Queries for the Databricks SQL dashboard (one tile each).
-- Run `USE workspace.olist_lakehouse;` first, or prefix the table names.

-- 1. KPI tiles: revenue, orders, average order value, late delivery rate
SELECT round(sum(payment_total), 0)               AS revenue,
       count(*)                                   AS orders,
       round(avg(payment_total), 2)               AS avg_order_value,
       round(avg(CAST(is_late AS INT)) * 100, 1)  AS late_delivery_pct,
       round(avg(review_score), 2)                AS avg_review_score
FROM fact_orders
WHERE order_status NOT IN ('canceled', 'unavailable');

-- 2. Line chart: monthly revenue and month-over-month growth
SELECT year_month, revenue, orders, revenue_mom_pct
FROM mart_monthly_revenue
ORDER BY year_month;

-- 3. Bar chart: sellers with the worst late-delivery rate (min 20 delivered orders)
SELECT seller_id, state, delivered_orders, late_delivery_pct, avg_review_score
FROM mart_seller_sla
ORDER BY late_delivery_pct DESC
LIMIT 15;

-- 4. Scatter: does lateness hurt reviews? (one point per seller)
SELECT seller_id, late_delivery_pct, avg_review_score, delivered_orders
FROM mart_seller_sla;

-- 5. Bar chart: review score by delivery outcome (the business case for fixing SLAs)
SELECT CASE WHEN is_late THEN 'Late' ELSE 'On time' END AS delivery,
       round(avg(review_score), 2) AS avg_review_score,
       count(*)                    AS orders
FROM fact_orders
WHERE is_delivered AND review_score IS NOT NULL
GROUP BY 1;

-- 6. Table: top categories by revenue
SELECT category, orders, revenue, late_delivery_pct, avg_review_score
FROM mart_category_performance
ORDER BY revenue DESC
LIMIT 15;

-- 7. Data health: latest data quality run
SELECT check_name, table_name, observed, passed, critical, detail
FROM dq_results
WHERE run_id = (SELECT max_by(run_id, run_at) FROM dq_results)
ORDER BY passed, check_name;
