"""Split the Olist Kaggle CSVs into monthly drop files to simulate data arriving over time.

Usage:
    python scripts/split_by_month.py --source path/to/olist_csvs --out landing_out

Output (one folder per entity, ready to upload to the Databricks landing volume):
    landing_out/orders/orders_2017_01.csv
    landing_out/order_items/order_items_2017_01.csv
    landing_out/payments/payments_2017_01.csv
    landing_out/reviews/reviews_2017_01.csv
    landing_out/customers/customers.csv            (reference data, one file)
    landing_out/sellers/sellers.csv
    landing_out/products/products.csv
    landing_out/category_translation/category_translation.csv

Upload a few months first, run the pipeline, then upload more months and run again:
only the new files are processed. That is the incremental-load demo.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

TRANSACTIONAL = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
}
REFERENCE = {
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def read(source: Path, filename: str) -> pd.DataFrame:
    path = source / filename
    if not path.exists():
        raise SystemExit(f"Missing {path}. Download the dataset from Kaggle: olistbr/brazilian-ecommerce")
    # Keep everything as text so the files stay byte-for-byte faithful to the source.
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def split(source: Path, out: Path, start: str | None, end: str | None) -> dict[str, int]:
    orders = read(source, TRANSACTIONAL["orders"])
    month = pd.to_datetime(orders["order_purchase_timestamp"], errors="coerce").dt.strftime("%Y_%m")
    order_month = pd.Series(month.values, index=orders["order_id"]).dropna()
    order_month = order_month[~order_month.index.duplicated()]

    months = sorted(order_month.unique())
    if start:
        months = [m for m in months if m >= start.replace("-", "_")]
    if end:
        months = [m for m in months if m <= end.replace("-", "_")]

    counts: dict[str, int] = {}
    for entity, filename in TRANSACTIONAL.items():
        df = orders if entity == "orders" else read(source, filename)
        df = df.assign(_month=df["order_id"].map(order_month))
        folder = out / entity
        folder.mkdir(parents=True, exist_ok=True)
        written = 0
        for m in months:
            part = df[df["_month"] == m].drop(columns="_month")
            if part.empty:
                continue
            part.to_csv(folder / f"{entity}_{m}.csv", index=False)
            written += 1
        counts[entity] = written

    for entity, filename in REFERENCE.items():
        df = read(source, filename)
        folder = out / entity
        folder.mkdir(parents=True, exist_ok=True)
        df.to_csv(folder / f"{entity}.csv", index=False)
        counts[entity] = 1
    return counts


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", required=True, type=Path, help="folder with the Olist CSVs")
    ap.add_argument("--out", default=Path("landing_out"), type=Path)
    ap.add_argument("--start", help="first month to write, e.g. 2017-01")
    ap.add_argument("--end", help="last month to write, e.g. 2017-06")
    args = ap.parse_args()
    for entity, n in split(args.source, args.out, args.start, args.end).items():
        print(f"{entity:22s} {n:3d} file(s)")
    print(f"Done. Upload the folders inside {args.out}/ to the Databricks landing volume.")


if __name__ == "__main__":
    main()
