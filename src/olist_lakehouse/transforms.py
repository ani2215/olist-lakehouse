"""Bronze -> silver transformations for the Olist lakehouse.

Every entity is described by an EntitySpec:
  * keys      - the business key used for de-duplication and MERGE upserts
  * cast      - turns the all-string bronze columns into typed, cleaned columns
  * rules     - named data quality rules; a row that fails any rule is quarantined

The functions here are pure PySpark so they can be unit tested locally
(see tests/test_transforms.py) and reused by the Databricks notebooks.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Dict, List, Tuple

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
VALID_ORDER_STATUSES = [
    "created", "approved", "invoiced", "processing",
    "shipped", "delivered", "canceled", "unavailable",
]
# Columns added by the bronze layer; carried through for lineage.
META_COLS = ["_source_file", "_ingested_at"]


def _ts(c: str) -> Column:
       return F.try_to_timestamp(F.trim(F.col(c)), F.lit(TS_FORMAT))


def _str(c: str) -> Column:
    """Trim and turn empty strings into nulls."""
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def _dbl(c: str) -> Column:
    return F.trim(F.col(c)).try_cast("double")


def _int(c: str) -> Column:
    return F.trim(F.col(c)).try_cast("int")


# ---------------------------------------------------------------- casts
def cast_orders(df: DataFrame) -> DataFrame:
    out = df.select(
        _str("order_id").alias("order_id"),
        _str("customer_id").alias("customer_id"),
        F.lower(_str("order_status")).alias("order_status"),
        _ts("order_purchase_timestamp").alias("purchase_ts"),
        _ts("order_approved_at").alias("approved_ts"),
        _ts("order_delivered_carrier_date").alias("delivered_carrier_ts"),
        _ts("order_delivered_customer_date").alias("delivered_customer_ts"),
        _ts("order_estimated_delivery_date").alias("estimated_delivery_ts"),
        *META_COLS,
    )
    return (
        out.withColumn("is_delivered", F.col("delivered_customer_ts").isNotNull())
        .withColumn(
            "delivery_days",
            F.round(
                (F.unix_timestamp("delivered_customer_ts") - F.unix_timestamp("purchase_ts")) / 86400.0, 1
            ),
        )
        .withColumn(
            "is_late",
            F.when(
                F.col("delivered_customer_ts").isNotNull(),
                F.to_date("delivered_customer_ts") > F.to_date("estimated_delivery_ts"),
            ),
        )
    )


def cast_order_items(df: DataFrame) -> DataFrame:
    return df.select(
        _str("order_id").alias("order_id"),
        _int("order_item_id").alias("order_item_id"),
        _str("product_id").alias("product_id"),
        _str("seller_id").alias("seller_id"),
        _ts("shipping_limit_date").alias("shipping_limit_ts"),
        _dbl("price").alias("price"),
        _dbl("freight_value").alias("freight_value"),
        *META_COLS,
    )


def cast_payments(df: DataFrame) -> DataFrame:
    return df.select(
        _str("order_id").alias("order_id"),
        _int("payment_sequential").alias("payment_sequential"),
        F.lower(_str("payment_type")).alias("payment_type"),
        _int("payment_installments").alias("payment_installments"),
        _dbl("payment_value").alias("payment_value"),
        *META_COLS,
    )


def cast_reviews(df: DataFrame) -> DataFrame:
    return df.select(
        _str("review_id").alias("review_id"),
        _str("order_id").alias("order_id"),
        _int("review_score").alias("review_score"),
        _str("review_comment_title").alias("review_comment_title"),
        _str("review_comment_message").alias("review_comment_message"),
        _ts("review_creation_date").alias("review_created_ts"),
        _ts("review_answer_timestamp").alias("review_answered_ts"),
        *META_COLS,
    )


def cast_customers(df: DataFrame) -> DataFrame:
    return df.select(
        _str("customer_id").alias("customer_id"),
        _str("customer_unique_id").alias("customer_unique_id"),
        _str("customer_zip_code_prefix").alias("zip_code_prefix"),
        F.initcap(_str("customer_city")).alias("city"),
        F.upper(_str("customer_state")).alias("state"),
        *META_COLS,
    )


def cast_sellers(df: DataFrame) -> DataFrame:
    return df.select(
        _str("seller_id").alias("seller_id"),
        _str("seller_zip_code_prefix").alias("zip_code_prefix"),
        F.initcap(_str("seller_city")).alias("city"),
        F.upper(_str("seller_state")).alias("state"),
        *META_COLS,
    )


def cast_products(df: DataFrame) -> DataFrame:
    # The source file really spells these columns "lenght".
    return df.select(
        _str("product_id").alias("product_id"),
        _str("product_category_name").alias("category_name_pt"),
        _int("product_photos_qty").alias("photos_qty"),
        _dbl("product_weight_g").alias("weight_g"),
        _dbl("product_length_cm").alias("length_cm"),
        _dbl("product_height_cm").alias("height_cm"),
        _dbl("product_width_cm").alias("width_cm"),
        *META_COLS,
    )


def cast_category_translation(df: DataFrame) -> DataFrame:
    return df.select(
        _str("product_category_name").alias("category_name_pt"),
        _str("product_category_name_english").alias("category_name_en"),
        *META_COLS,
    )


# ---------------------------------------------------------------- specs
Rule = Tuple[str, Column]


@dataclass(frozen=True)
class EntitySpec:
    name: str
    keys: List[str]
    cast: Callable[[DataFrame], DataFrame]
    rules: Callable[[], List[Rule]] = field(default=lambda: [])


def _not_null(*cols: str) -> List[Rule]:
    return [(f"{c}_not_null", F.col(c).isNotNull()) for c in cols]


ENTITIES: Dict[str, EntitySpec] = {
    "orders": EntitySpec(
        "orders", ["order_id"], cast_orders,
        lambda: _not_null("order_id", "customer_id", "purchase_ts") + [
            ("valid_status", F.col("order_status").isin(VALID_ORDER_STATUSES)),
            ("delivery_after_purchase",
             F.col("delivered_customer_ts").isNull()
             | (F.col("delivered_customer_ts") >= F.col("purchase_ts"))),
        ],
    ),
    "order_items": EntitySpec(
        "order_items", ["order_id", "order_item_id"], cast_order_items,
        lambda: _not_null("order_id", "order_item_id", "product_id", "seller_id", "price") + [
            ("price_non_negative", F.col("price") >= 0),
            ("freight_non_negative", F.coalesce(F.col("freight_value"), F.lit(0.0)) >= 0),
        ],
    ),
    "payments": EntitySpec(
        "payments", ["order_id", "payment_sequential"], cast_payments,
        lambda: _not_null("order_id", "payment_sequential", "payment_value") + [
            ("payment_non_negative", F.col("payment_value") >= 0),
        ],
    ),
    "reviews": EntitySpec(
        "reviews", ["review_id", "order_id"], cast_reviews,
        lambda: _not_null("review_id", "order_id") + [
            ("score_1_to_5", F.col("review_score").between(1, 5)),
        ],
    ),
    "customers": EntitySpec(
        "customers", ["customer_id"], cast_customers,
        lambda: _not_null("customer_id", "customer_unique_id"),
    ),
    "sellers": EntitySpec("sellers", ["seller_id"], cast_sellers, lambda: _not_null("seller_id")),
    "products": EntitySpec("products", ["product_id"], cast_products, lambda: _not_null("product_id")),
    "category_translation": EntitySpec(
        "category_translation", ["category_name_pt"], cast_category_translation,
        lambda: _not_null("category_name_pt", "category_name_en"),
    ),
}


# ---------------------------------------------------------------- quality
def apply_rules(df: DataFrame, rules: List[Rule]) -> DataFrame:
    """Add a `_dq_errors` array listing every rule the row fails.

    A rule that evaluates to NULL counts as a failure, so missing values
    can never slip through silently.
    """
    if not rules:
        return df.withColumn("_dq_errors", F.array().cast("array<string>"))
    checks = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules]
    return df.withColumn("_dq_errors", F.filter(F.array(*checks), lambda x: x.isNotNull()))


def split_valid_invalid(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    valid = df.filter(F.size("_dq_errors") == 0).drop("_dq_errors")
    invalid = df.filter(F.size("_dq_errors") > 0)
    return valid, invalid


def latest_per_key(df: DataFrame, keys: List[str], order_col: str = "_ingested_at") -> DataFrame:
    """Keep one row per business key: the most recently ingested one."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def to_quarantine(invalid: DataFrame, entity: str) -> DataFrame:
    payload_cols = [c for c in invalid.columns if c not in ("_dq_errors", *META_COLS)]
    return invalid.select(
        F.lit(entity).alias("entity"),
        F.col("_dq_errors").alias("failed_rules"),
        F.to_json(F.struct(*payload_cols)).alias("record_json"),
        "_source_file",
        "_ingested_at",
        F.current_timestamp().alias("_quarantined_at"),
    )


def transform_batch(raw: DataFrame, spec: EntitySpec) -> Tuple[DataFrame, DataFrame]:
    """Bronze batch -> (clean, de-duplicated rows; quarantine rows)."""
    typed = spec.cast(raw)
    checked = apply_rules(typed, spec.rules())
    valid, invalid = split_valid_invalid(checked)
    return latest_per_key(valid, spec.keys), to_quarantine(invalid, spec.name)
