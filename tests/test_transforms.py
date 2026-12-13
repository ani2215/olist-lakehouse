"""Unit tests for the silver transformation logic.

Run locally:  pip install -r requirements-dev.txt && pytest -q
(Needs Java 11+ for a local Spark session.)
"""
import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import SparkSession  # noqa: E402

from olist_lakehouse.transforms import ENTITIES, transform_batch  # noqa: E402

T0 = datetime(2024, 1, 1, 0, 0, 0)
T1 = datetime(2024, 1, 2, 0, 0, 0)


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield s
    s.stop()


def bronze(spark, rows, columns):
    """Build a bronze-like DataFrame: all strings plus lineage columns."""
    return spark.createDataFrame(
        [(*r, "file.csv", ts) for r, ts in rows],
        ", ".join(f"{c} string" for c in columns) + ", _source_file string, _ingested_at timestamp",
    )


ORDER_COLS = [
    "order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
    "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date",
]


def test_orders_cast_and_late_flag(spark):
    df = bronze(spark, [
        (("o1", "c1", " Delivered ", "2017-01-01 10:00:00", "", "", "2017-01-12 10:00:00", "2017-01-10 00:00:00"), T0),
        (("o2", "c2", "delivered", "2017-01-01 10:00:00", "", "", "2017-01-05 10:00:00", "2017-01-10 00:00:00"), T0),
    ], ORDER_COLS)
    clean, bad = transform_batch(df, ENTITIES["orders"])
    rows = {r.order_id: r for r in clean.collect()}
    assert bad.count() == 0
    assert rows["o1"].order_status == "delivered"   # trimmed + lower-cased
    assert rows["o1"].is_late is True
    assert rows["o2"].is_late is False
    assert rows["o2"].delivery_days == 4.0


def test_orders_bad_rows_are_quarantined_with_reasons(spark):
    df = bronze(spark, [
        (("o3", "", "delivered", "2017-01-01 10:00:00", "", "", "", ""), T0),          # missing customer
        (("o4", "c4", "teleported", "2017-01-01 10:00:00", "", "", "", ""), T0),       # bad status
        (("o5", "c5", "delivered", "2017-01-10 10:00:00", "", "", "2017-01-01 10:00:00", ""), T0),  # delivered before purchase
    ], ORDER_COLS)
    clean, bad = transform_batch(df, ENTITIES["orders"])
    assert clean.count() == 0
    reasons = {r.record_json: set(r.failed_rules) for r in bad.collect()}
    flat = set().union(*reasons.values())
    assert {"customer_id_not_null", "valid_status", "delivery_after_purchase"} <= flat
    assert all(r.entity == "orders" for r in bad.collect())


def test_latest_version_wins_on_duplicate_keys(spark):
    cols = ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"]
    df = bronze(spark, [
        (("o1", "1", "p1", "s1", "", "10.00", "2.00"), T0),
        (("o1", "1", "p1", "s1", "", "12.50", "2.00"), T1),   # re-sent later with a corrected price
    ], cols)
    clean, _ = transform_batch(df, ENTITIES["order_items"])
    rows = clean.collect()
    assert len(rows) == 1
    assert rows[0].price == 12.5


def test_negative_price_and_bad_review_score_rejected(spark):
    item_cols = ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"]
    items = bronze(spark, [(("o1", "1", "p1", "s1", "", "-5", "1"), T0)], item_cols)
    _, bad_items = transform_batch(items, ENTITIES["order_items"])
    assert bad_items.first().failed_rules == ["price_non_negative"]

    review_cols = ["review_id", "order_id", "review_score", "review_comment_title",
                   "review_comment_message", "review_creation_date", "review_answer_timestamp"]
    reviews = bronze(spark, [(("r1", "o1", "9", "", "", "", ""), T0)], review_cols)
    _, bad_reviews = transform_batch(reviews, ENTITIES["reviews"])
    assert bad_reviews.first().failed_rules == ["score_1_to_5"]
