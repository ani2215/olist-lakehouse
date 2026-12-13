# Olist E-Commerce Lakehouse on Databricks

A medallion lakehouse (bronze → silver → gold) that loads ~100K real e-commerce orders incrementally, quarantines bad data, and models it into a star schema and business marts that answer two questions:

1. **Which sellers miss their delivery promises, and does it hurt customer reviews?**
2. **Where is revenue growing or slowing, by month and by product category?**

**Stack:** Databricks (Free Edition, serverless) · PySpark · Delta Lake · Auto Loader · Unity Catalog volumes · Databricks SQL · Asset Bundles · pytest

---

## Architecture

```mermaid
flowchart LR
    A[Kaggle CSVs] -->|split_by_month.py| B[Landing volume<br/>monthly files]
    B -->|Auto Loader<br/>availableNow| C[(Bronze<br/>raw strings + lineage)]
    C -->|foreachBatch<br/>validate · dedupe · MERGE| D[(Silver<br/>typed, clean)]
    C -.->|failed rules| Q[(silver_quarantine)]
    D -->|SQL| E[(Gold<br/>star schema + marts)]
    E --> F[Dashboard]
    E --> G[(dq_results)]
```

| Layer | Tables | What happens |
| --- | --- | --- |
| Bronze | `bronze_<entity>` (8) | Auto Loader picks up only new files; all columns kept as strings; `_source_file`, `_ingested_at`, `_rescued_data` for lineage and schema drift |
| Silver | `silver_<entity>` (8), `silver_quarantine` | Typed and cleaned; 25 named rules; failing rows quarantined with the rules they broke; latest version per business key; `MERGE` upsert so reruns are idempotent |
| Gold | `dim_customer`, `dim_seller`, `dim_product`, `dim_date`, `fact_order_items`, `fact_orders`, `mart_seller_sla`, `mart_monthly_revenue`, `mart_category_performance` | Star schema plus business marts |
| Quality | `dq_results` | Key uniqueness, referential integrity, payment reconciliation, quarantine rate; critical failures stop the job |

## Results

> Fill these in after your first full run. Real numbers make the project credible.

| Metric | Value |
| --- | --- |
| Orders processed | _e.g. 99,441_ |
| Rows across all silver tables | _…_ |
| Rows quarantined (and top reason) | _…_ |
| Full pipeline run time (serverless) | _…_ |
| Incremental run, 1 new month | _… (only new files read)_ |
| Late delivery rate | _…%_ |
| Avg review: late vs on-time orders | _… vs …_ |

**Key finding:** _one sentence, e.g. "Late orders average X stars vs Y on time; the 15 worst sellers account for Z% of late deliveries."_

_Add dashboard screenshots to `docs/` and embed them here._

## Design decisions

- **Strings in bronze.** Bronze is a faithful copy of the source. Typing in silver means a bad value is quarantined and explained, not silently turned into null by schema inference.
- **Quarantine, don't drop.** Every rejected row is kept with the exact rules it failed, so data issues can be traced back to the source file.
- **Incremental everywhere.** Auto Loader checkpoints track which files were loaded; silver streams only new bronze rows with `availableNow`, so the same code works for a backfill or a daily run.
- **Idempotent upserts.** `MERGE` on business keys, keeping the most recently ingested version, so re-sent or corrected files never create duplicates.
- **Tested logic.** Transformations live in `src/` as plain PySpark and are unit tested with pytest, separate from notebooks.
- **Gold is rebuilt.** At this data size a full rebuild of gold from silver is cheap and always consistent.

## How to run

1. **Get the data.** Download *Brazilian E-Commerce Public Dataset by Olist* from Kaggle and unzip it to `data/`.
2. **Split into monthly drops.**
   ```bash
   pip install pandas
   python scripts/split_by_month.py --source data --out landing_out --end 2017-06
   ```
3. **Databricks.** Sign up for Databricks Free Edition. In **Workspace**, create a Git folder from this repo (or import the files).
4. **Setup.** Run `notebooks/01_setup.py`. It creates the schema `workspace.olist_lakehouse` and the `landing` and `checkpoints` volumes.
5. **Upload.** In **Catalog → workspace → olist_lakehouse → landing**, upload each folder's files from `landing_out/` into the matching folder.
6. **Run the pipeline** in order: `02_bronze_ingest` → `03_silver_clean` → `04_gold_model` → `05_data_quality`. Or deploy the job: `databricks bundle deploy && databricks bundle run olist_lakehouse_job`.
7. **Show incremental loading.** Run the split script again without `--end`, upload only the new month files, rerun the job, and note that bronze reads only the new files.
8. **Dashboard.** Create a Databricks SQL dashboard from `dashboards/dashboard_queries.sql`.

**Tests:** `pip install -r requirements-dev.txt && pytest -q` (needs Java 11+).

## Repo layout

```
notebooks/   00_config · 01_setup · 02_bronze_ingest · 03_silver_clean · 04_gold_model · 05_data_quality
src/         olist_lakehouse/transforms.py  (casts, rules, dedupe, quarantine)
tests/       unit tests for the transformation logic
scripts/     split_by_month.py  (simulates monthly data arrival)
dashboards/  SQL for each dashboard tile
databricks.yml  job definition (Asset Bundle)
```

## Data

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), released under CC BY-NC-SA 4.0. Raw data is not committed to this repo.
