"""Silver fact table transforms: order_items, order_payments, order_reviews, orders."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

from src.pipeline.silver.config import SilverConfig, SilverTableStats
from src.pipeline.silver.helpers import (
    add_lineage,
    clean_nullable_string,
    clean_review_text,
    concat_caveats,
    dedup_by_pk,
    log_table_stats,
    quarantine_null_pk,
    read_bronze_clean,
    write_and_measure,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

ORDERS_REQUIRED_COLS = (
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
)
ORDER_ITEMS_REQUIRED_COLS = (
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    "shipping_limit_date",
    "price",
    "freight_value",
)
ORDER_PAYMENTS_REQUIRED_COLS = (
    "order_id",
    "payment_sequential",
    "payment_type",
    "payment_installments",
    "payment_value",
)
ORDER_REVIEWS_REQUIRED_COLS = (
    "review_id",
    "order_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp",
)


def load_orders_typed(
    spark: SparkSession,
    bronze_uri: str,
    quarantine_uri: str,
    null_pk_quarantine_uri: str,
    silver_cfg: SilverConfig,
) -> tuple[DataFrame, int, int, int]:
    from pyspark.sql import functions as F

    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "orders",
        bronze_uri,
        quarantine_uri,
        silver_cfg.on_corrupt,
        ORDERS_REQUIRED_COLS,
    )

    purchase_str = clean_nullable_string("order_purchase_timestamp")
    approved_str = clean_nullable_string("order_approved_at")
    carrier_str = clean_nullable_string("order_delivered_carrier_date")
    delivered_str = clean_nullable_string("order_delivered_customer_date")
    estimated_str = clean_nullable_string("order_estimated_delivery_date")

    purchase_ts = purchase_str.try_cast("timestamp")
    approved_ts = approved_str.try_cast("timestamp")
    carrier_ts = carrier_str.try_cast("timestamp")
    delivered_ts = delivered_str.try_cast("timestamp")
    estimated_ts = estimated_str.try_cast("timestamp")

    has_cast_error = F.coalesce(
        (purchase_str.isNotNull() & purchase_ts.isNull())
        | (approved_str.isNotNull() & approved_ts.isNull())
        | (carrier_str.isNotNull() & carrier_ts.isNull())
        | (delivered_str.isNotNull() & delivered_ts.isNull())
        | (estimated_str.isNotNull() & estimated_ts.isNull()),
        F.lit(False),
    )

    select_exprs = [
        clean_nullable_string("order_id").alias("order_id"),
        clean_nullable_string("customer_id").alias("customer_id"),
        F.lower(clean_nullable_string("order_status")).alias("order_status"),
        purchase_ts.alias("order_purchase_ts"),
        approved_ts.alias("order_approved_ts"),
        carrier_ts.alias("order_carrier_ts"),
        delivered_ts.alias("order_delivered_ts"),
        estimated_ts.alias("order_estimated_ts"),
        has_cast_error.alias("has_cast_error"),
    ]
    if "_ingested_at" in raw_df.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_df.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "orders",
        ["order_id"],
        null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )
    dedup_df = dedup_by_pk(
        valid_pk_df,
        ["order_id"],
        [F.col("order_purchase_ts").desc_nulls_last(), F.col("customer_id").asc_nulls_last()],
    )
    return dedup_df, input_rows, corrupt_rows, null_pk_quarantined


def build_order_items(
    spark: SparkSession,
    bronze_uri: str,
    quarantine_uri: str,
    null_pk_quarantine_uri: str,
    output_uri: str,
    orders_typed: DataFrame,
    products_id_lookup: DataFrame,
    sellers_id_lookup: DataFrame,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
    silver_cfg: SilverConfig,
) -> SilverTableStats:
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "order_items",
        bronze_uri,
        quarantine_uri,
        silver_cfg.on_corrupt,
        ORDER_ITEMS_REQUIRED_COLS,
    )

    item_id_str = clean_nullable_string("order_item_id")
    ship_str = clean_nullable_string("shipping_limit_date")
    price_str = clean_nullable_string("price")
    freight_str = clean_nullable_string("freight_value")

    item_id = item_id_str.try_cast("int")
    ship_ts_raw = ship_str.try_cast("timestamp")
    price = price_str.try_cast("decimal(12, 2)")
    freight = freight_str.try_cast("decimal(12, 2)")

    has_cast_error = F.coalesce(
        (item_id_str.isNotNull() & item_id.isNull())
        | (ship_str.isNotNull() & ship_ts_raw.isNull())
        | (price_str.isNotNull() & price.isNull())
        | (freight_str.isNotNull() & freight.isNull()),
        F.lit(False),
    )

    select_exprs = [
        clean_nullable_string("order_id").alias("order_id"),
        item_id.alias("order_item_id"),
        clean_nullable_string("product_id").alias("product_id"),
        clean_nullable_string("seller_id").alias("seller_id"),
        ship_ts_raw.alias("_ship_ts_raw"),
        price.alias("price"),
        freight.alias("freight_value"),
        has_cast_error.alias("has_cast_error"),
    ]
    if "_ingested_at" in raw_df.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_df.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "order_items",
        ["order_id", "order_item_id"],
        null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )
    dedup_df = dedup_by_pk(
        valid_pk_df,
        ["order_id", "order_item_id"],
        [F.col("price").desc_nulls_last(), F.col("seller_id").asc_nulls_last()],
    )

    orders_ref = orders_typed.select(
        F.col("order_id").alias("_ord_id"),
        F.col("order_purchase_ts"),
    )
    joined_df = (
        dedup_df.join(orders_ref, dedup_df["order_id"] == orders_ref["_ord_id"], "left")
        .join(
            F.broadcast(products_id_lookup),
            dedup_df["product_id"] == products_id_lookup["_prod_id"],
            "left",
        )
        .join(
            F.broadcast(sellers_id_lookup),
            dedup_df["seller_id"] == sellers_id_lookup["_sell_id"],
            "left",
        )
    )

    has_orphan_order = F.col("_ord_id").isNull()
    has_orphan_product = F.col("product_id").isNull() | F.col("_prod_id").isNull()
    has_orphan_seller = F.col("seller_id").isNull() | F.col("_sell_id").isNull()

    ship_year = F.year("_ship_ts_raw")
    has_invalid_ship = F.coalesce(
        F.col("_ship_ts_raw").isNotNull()
        & (
            (
                F.col("order_purchase_ts").isNotNull()
                & (
                    (
                        F.datediff(F.to_date("_ship_ts_raw"), F.to_date("order_purchase_ts"))
                        > F.lit(silver_cfg.max_shipping_limit_days)
                    )
                    | (F.col("_ship_ts_raw") < F.col("order_purchase_ts"))
                )
            )
            | (
                F.col("order_purchase_ts").isNull()
                & (
                    (ship_year < F.lit(silver_cfg.sanity_min_year))
                    | (ship_year > F.lit(silver_cfg.sanity_max_year))
                )
            )
        ),
        F.lit(False),
    )
    has_negative_amount = F.coalesce(
        (F.col("price") < 0) | (F.col("freight_value") < 0),
        F.lit(False),
    )
    has_zero_price = F.coalesce(F.col("price") == 0, F.lit(False))
    is_free_shipping = F.coalesce(F.col("freight_value") == 0, F.lit(False))

    result_df = (
        joined_df.withColumn("has_orphan_order", has_orphan_order)
        .withColumn("has_orphan_product", has_orphan_product)
        .withColumn("has_orphan_seller", has_orphan_seller)
        .withColumn("has_invalid_shipping_limit", has_invalid_ship)
        .withColumn(
            "shipping_limit_date",
            F.when(~F.col("has_invalid_shipping_limit"), F.col("_ship_ts_raw")),
        )
        .withColumn("has_negative_amount", has_negative_amount)
        .withColumn("has_zero_price", has_zero_price)
        .withColumn("is_free_shipping", is_free_shipping)
        .withColumn(
            "gross_item_value",
            F.when(
                F.col("price").isNotNull() & F.col("freight_value").isNotNull(),
                (F.col("price") + F.col("freight_value")).try_cast("decimal(12, 2)"),
            ),
        )
        .withColumn(
            "freight_to_price_ratio",
            F.when(
                F.col("price") > 0,
                F.round(
                    F.try_divide(
                        F.col("freight_value").cast("double"),
                        F.col("price").cast("double"),
                    ),
                    4,
                ).try_cast("decimal(10, 4)"),
            ),
        )
        .withColumn("purchase_year", F.year("order_purchase_ts"))
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("has_orphan_order"), F.lit("orphan_order")),
                F.when(F.col("has_orphan_product"), F.lit("orphan_product")),
                F.when(F.col("has_orphan_seller"), F.lit("orphan_seller")),
                F.when(F.col("has_invalid_shipping_limit"), F.lit("invalid_shipping_limit")),
                F.when(F.col("has_negative_amount"), F.lit("negative_amount")),
                F.when(F.col("has_zero_price"), F.lit("zero_price")),
                F.when(F.col("has_cast_error"), F.lit("cast_error")),
            ),
        )
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
            "gross_item_value",
            "freight_to_price_ratio",
            "purchase_year",
            "is_free_shipping",
            "has_invalid_shipping_limit",
            "has_negative_amount",
            "has_zero_price",
            "has_orphan_order",
            "has_orphan_product",
            "has_orphan_seller",
            "has_cast_error",
            "data_caveat",
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
        orphan_cols=("has_orphan_order", "has_orphan_product", "has_orphan_seller"),
    )
    stats = SilverTableStats(
        table="order_items",
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        duplicate_pk_dropped=max(0, input_rows - corrupt_rows - null_pk_quarantined - output_rows),
        output_rows=output_rows,
        cast_error_rows=cast_error_rows,
        orphan_fk_rows=orphan_fk_rows,
        flagged_rows=flagged_rows,
        elapsed_s=time.monotonic() - t0,
    )
    log_table_stats(run_id, stats)
    return stats


def build_order_payments(
    spark: SparkSession,
    bronze_uri: str,
    quarantine_uri: str,
    null_pk_quarantine_uri: str,
    output_uri: str,
    orders_typed: DataFrame,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
    silver_cfg: SilverConfig,
) -> SilverTableStats:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "order_payments",
        bronze_uri,
        quarantine_uri,
        silver_cfg.on_corrupt,
        ORDER_PAYMENTS_REQUIRED_COLS,
    )

    seq_str = clean_nullable_string("payment_sequential")
    inst_str = clean_nullable_string("payment_installments")
    val_str = clean_nullable_string("payment_value")

    pay_seq = seq_str.try_cast("int")
    pay_inst = inst_str.try_cast("int")
    pay_val = val_str.try_cast("decimal(12, 2)")

    has_cast_error = F.coalesce(
        (seq_str.isNotNull() & pay_seq.isNull())
        | (inst_str.isNotNull() & pay_inst.isNull())
        | (val_str.isNotNull() & pay_val.isNull()),
        F.lit(False),
    )

    select_exprs = [
        clean_nullable_string("order_id").alias("order_id"),
        pay_seq.alias("payment_sequential"),
        F.lower(clean_nullable_string("payment_type")).alias("payment_type"),
        pay_inst.alias("payment_installments"),
        pay_val.alias("payment_value"),
        has_cast_error.alias("has_cast_error"),
    ]
    if "_ingested_at" in raw_df.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_df.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "order_payments",
        ["order_id", "payment_sequential"],
        null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )
    dedup_df = dedup_by_pk(
        valid_pk_df,
        ["order_id", "payment_sequential"],
        [F.col("payment_value").desc_nulls_last(), F.col("payment_type").asc_nulls_last()],
    )

    orders_ref = orders_typed.select(F.col("order_id").alias("_ord_id"))
    joined_df = dedup_df.join(orders_ref, dedup_df["order_id"] == orders_ref["_ord_id"], "left")

    w_ord = Window.partitionBy("order_id").orderBy(F.col("payment_sequential").asc_nulls_last())
    w_ord_all = Window.partitionBy("order_id")

    is_zero_voucher = F.coalesce(
        (F.col("payment_type") == "voucher") & (F.col("payment_value") == 0),
        F.lit(False),
    )
    has_payment_anomaly = F.coalesce(
        (F.col("payment_type") == "not_defined")
        | F.col("payment_type").isNull()
        | F.col("payment_value").isNull()
        | (F.col("payment_value") < 0)
        | ((F.col("payment_value") == 0) & ~is_zero_voucher)
        | F.col("payment_installments").isNull()
        | (F.col("payment_installments") <= 0),
        F.lit(True),
    )

    result_df = (
        joined_df.withColumn("has_orphan_order", F.col("_ord_id").isNull())
        .drop("_ord_id")
        .withColumn("payment_seq_rank", F.row_number().over(w_ord))
        .withColumn("is_primary_payment", F.col("payment_seq_rank") == 1)
        .withColumn(
            "has_missing_seq_one",
            F.coalesce(F.min("payment_sequential").over(w_ord_all) > 1, F.lit(False)),
        )
        .withColumn("is_zero_value_voucher", is_zero_voucher)
        .withColumn("has_payment_anomaly", has_payment_anomaly)
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("has_orphan_order"), F.lit("orphan_order")),
                F.when(F.col("has_missing_seq_one"), F.lit("missing_seq_one")),
                F.when(F.col("has_payment_anomaly"), F.lit("payment_anomaly")),
                F.when(F.col("has_cast_error"), F.lit("cast_error")),
            ),
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
        orphan_cols=("has_orphan_order",),
    )
    stats = SilverTableStats(
        table="order_payments",
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        duplicate_pk_dropped=max(0, input_rows - corrupt_rows - null_pk_quarantined - output_rows),
        output_rows=output_rows,
        cast_error_rows=cast_error_rows,
        orphan_fk_rows=orphan_fk_rows,
        flagged_rows=flagged_rows,
        elapsed_s=time.monotonic() - t0,
    )
    log_table_stats(run_id, stats)
    return stats


def build_order_reviews(
    spark: SparkSession,
    bronze_uri: str,
    quarantine_uri: str,
    null_pk_quarantine_uri: str,
    output_uri: str,
    orders_typed: DataFrame,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
    silver_cfg: SilverConfig,
) -> SilverTableStats:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "order_reviews",
        bronze_uri,
        quarantine_uri,
        silver_cfg.on_corrupt,
        ORDER_REVIEWS_REQUIRED_COLS,
    )

    score_str = clean_nullable_string("review_score")
    creation_str = clean_nullable_string("review_creation_date")
    answer_str = clean_nullable_string("review_answer_timestamp")

    score = score_str.try_cast("int")
    creation_ts = creation_str.try_cast("timestamp")
    answer_ts = answer_str.try_cast("timestamp")

    title_clean, title_hidden = clean_review_text("review_comment_title")
    msg_clean, msg_hidden = clean_review_text("review_comment_message")

    has_cast_error = F.coalesce(
        (score_str.isNotNull() & score.isNull())
        | (creation_str.isNotNull() & creation_ts.isNull())
        | (answer_str.isNotNull() & answer_ts.isNull()),
        F.lit(False),
    )

    select_exprs = [
        clean_nullable_string("review_id").alias("review_id"),
        clean_nullable_string("order_id").alias("order_id"),
        score.alias("review_score"),
        title_clean.alias("review_comment_title"),
        msg_clean.alias("review_comment_message"),
        F.to_date(creation_ts).alias("review_creation_dt"),
        answer_ts.alias("review_answer_ts"),
        (title_hidden | msg_hidden).alias("had_hidden_missing_text"),
        has_cast_error.alias("has_cast_error"),
    ]
    if "_ingested_at" in raw_df.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_df.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "order_reviews",
        ["review_id", "order_id"],
        null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )
    dedup_df = dedup_by_pk(
        valid_pk_df,
        ["review_id", "order_id"],
        [
            F.col("review_answer_ts").desc_nulls_last(),
            F.col("review_creation_dt").desc_nulls_last(),
        ],
    )

    orders_ref = orders_typed.select(
        F.col("order_id").alias("_ord_id"),
        "order_status",
        "order_purchase_ts",
        "order_delivered_ts",
    )
    joined_df = dedup_df.join(orders_ref, dedup_df["order_id"] == orders_ref["_ord_id"], "left")

    has_orphan_order = F.col("_ord_id").isNull()
    has_invalid_score = F.coalesce(
        F.col("review_score").isNull() | ~F.col("review_score").between(1, 5),
        F.lit(True),
    )
    has_shared_review_id = F.coalesce(
        F.col("review_id").isNotNull() & (F.count("*").over(Window.partitionBy("review_id")) > 1),
        F.lit(False),
    )
    has_multiple_reviews = F.coalesce(
        F.count("*").over(Window.partitionBy("order_id")) > 1,
        F.lit(False),
    )
    has_review_before_purchase = F.coalesce(
        F.col("review_creation_dt").isNotNull()
        & F.col("order_purchase_ts").isNotNull()
        & (F.col("review_creation_dt") < F.to_date("order_purchase_ts")),
        F.lit(False),
    )
    is_reviewed_before_delivery = F.coalesce(
        (F.col("order_status") == "delivered")
        & F.col("review_creation_dt").isNotNull()
        & F.col("order_delivered_ts").isNotNull()
        & (F.col("review_creation_dt") < F.to_date("order_delivered_ts")),
        F.lit(False),
    )

    # Only non-borrowed, non-pre-purchase reviews are eligible to be the canonical order review.
    w_latest = Window.partitionBy("order_id").orderBy(
        F.col("is_borrowed_shared_review").asc(),
        F.col("has_review_before_purchase").asc(),
        F.col("review_answer_ts").desc_nulls_last(),
        F.col("review_creation_dt").desc_nulls_last(),
        F.col("review_id").desc(),
    )

    result_df = (
        joined_df.withColumn("has_orphan_order", has_orphan_order)
        .drop("_ord_id")
        .withColumn("has_invalid_score", has_invalid_score)
        .withColumn("has_shared_review_id", has_shared_review_id)
        .withColumn("has_multiple_reviews", has_multiple_reviews)
        .withColumn("has_review_before_purchase", has_review_before_purchase)
        .withColumn("is_reviewed_before_delivery", is_reviewed_before_delivery)
        .withColumn(
            "is_borrowed_shared_review",
            F.col("has_shared_review_id") & F.col("has_review_before_purchase"),
        )
        .withColumn(
            "is_delivered_order_review",
            F.coalesce(F.col("order_status") == "delivered", F.lit(False)),
        )
        .withColumn(
            "is_post_title_form_launch",
            F.coalesce(
                F.col("review_creation_dt").isNotNull()
                & (
                    F.col("review_creation_dt")
                    >= F.lit(silver_cfg.title_form_launch_date).cast("date")
                ),
                F.lit(False),
            ),
        )
        .withColumn(
            "is_latest_order_review",
            (F.row_number().over(w_latest) == 1)
            & ~F.col("is_borrowed_shared_review")
            & ~F.col("has_review_before_purchase"),
        )
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("has_orphan_order"), F.lit("orphan_order")),
                F.when(F.col("is_borrowed_shared_review"), F.lit("borrowed_shared_review")),
                F.when(F.col("has_review_before_purchase"), F.lit("review_before_purchase")),
                F.when(F.col("is_reviewed_before_delivery"), F.lit("review_before_delivery")),
                F.when(F.col("has_shared_review_id"), F.lit("shared_review_id")),
                F.when(F.col("has_invalid_score"), F.lit("invalid_score")),
                F.when(F.col("has_cast_error"), F.lit("cast_error")),
            ),
        )
        .select(
            "review_id",
            "order_id",
            "order_status",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_dt",
            "review_answer_ts",
            "had_hidden_missing_text",
            "has_invalid_score",
            "has_shared_review_id",
            "has_multiple_reviews",
            "has_review_before_purchase",
            "is_reviewed_before_delivery",
            "is_borrowed_shared_review",
            "is_delivered_order_review",
            "is_post_title_form_launch",
            "is_latest_order_review",
            "has_orphan_order",
            "has_cast_error",
            "data_caveat",
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
        orphan_cols=("has_orphan_order",),
    )
    stats = SilverTableStats(
        table="order_reviews",
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        duplicate_pk_dropped=max(0, input_rows - corrupt_rows - null_pk_quarantined - output_rows),
        output_rows=output_rows,
        cast_error_rows=cast_error_rows,
        orphan_fk_rows=orphan_fk_rows,
        flagged_rows=flagged_rows,
        elapsed_s=time.monotonic() - t0,
    )
    log_table_stats(run_id, stats)
    return stats


def build_orders(
    spark: SparkSession,
    orders_typed: DataFrame,
    orders_input_rows: int,
    orders_corrupt_rows: int,
    orders_null_pk_quarantined: int,
    customers_silver_uri: str,
    items_silver_uri: str,
    payments_silver_uri: str,
    output_uri: str,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
    silver_cfg: SilverConfig,
) -> SilverTableStats:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    t0 = time.monotonic()

    customers_ref = spark.read.parquet(customers_silver_uri).select(
        F.col("customer_id").alias("_cust_id"),
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "has_geolocation_match",
    )

    # Use ANSI-safe try_cast on aggregated decimal totals so extreme injected values never crash.
    items_agg = (
        spark.read.parquet(items_silver_uri)
        .groupBy("order_id")
        .agg(
            F.count("*").cast("int").alias("item_count"),
            F.countDistinct("product_id").cast("int").alias("distinct_product_count"),
            F.countDistinct("seller_id").cast("int").alias("distinct_seller_count"),
            F.sum("price").alias("_raw_price_sum"),
            F.sum("freight_value").alias("_raw_freight_sum"),
            F.sum("gross_item_value").alias("_raw_gross_sum"),
        )
        .select(
            "order_id",
            "item_count",
            "distinct_product_count",
            "distinct_seller_count",
            F.col("_raw_price_sum").try_cast("decimal(12, 2)").alias("items_price_total"),
            F.col("_raw_freight_sum").try_cast("decimal(12, 2)").alias("items_freight_total"),
            F.col("_raw_gross_sum").try_cast("decimal(12, 2)").alias("order_gross_value"),
            (
                (
                    F.col("_raw_price_sum").isNotNull()
                    & F.col("_raw_price_sum").try_cast("decimal(12, 2)").isNull()
                )
                | (
                    F.col("_raw_freight_sum").isNotNull()
                    & F.col("_raw_freight_sum").try_cast("decimal(12, 2)").isNull()
                )
                | (
                    F.col("_raw_gross_sum").isNotNull()
                    & F.col("_raw_gross_sum").try_cast("decimal(12, 2)").isNull()
                )
            ).alias("_items_sum_overflow"),
        )
    )

    payments_agg = (
        spark.read.parquet(payments_silver_uri)
        .groupBy("order_id")
        .agg(
            F.sum("payment_value").alias("_raw_pay_sum"),
            F.count("*").cast("int").alias("payment_count"),
            F.max("payment_installments").cast("int").alias("max_installments"),
            F.max(F.when(F.col("is_primary_payment"), F.col("payment_type"))).alias(
                "primary_payment_type"
            ),
            F.coalesce(F.max(F.col("has_payment_anomaly").cast("int")) > 0, F.lit(False)).alias(
                "_pay_has_anomaly"
            ),
            F.coalesce(F.max(F.col("has_missing_seq_one").cast("int")) > 0, F.lit(False)).alias(
                "_pay_missing_seq_one"
            ),
        )
        .select(
            "order_id",
            F.col("_raw_pay_sum").try_cast("decimal(12, 2)").alias("payment_total"),
            "payment_count",
            "max_installments",
            "primary_payment_type",
            "_pay_has_anomaly",
            "_pay_missing_seq_one",
            (
                F.col("_raw_pay_sum").isNotNull()
                & F.col("_raw_pay_sum").try_cast("decimal(12, 2)").isNull()
            ).alias("_pay_sum_overflow"),
        )
    )

    base_df = (
        orders_typed.join(
            customers_ref,
            orders_typed["customer_id"] == customers_ref["_cust_id"],
            "left",
        )
        .join(items_agg, "order_id", "left")
        .join(payments_agg, "order_id", "left")
    )

    w_cust = Window.partitionBy("customer_unique_id").orderBy(
        F.col("order_purchase_ts").asc_nulls_last(),
        F.col("order_id").asc(),
    )
    has_cust_uid = F.col("customer_unique_id").isNotNull()

    zero_dec = F.lit(0).cast("decimal(12, 2)")
    tolerance_dec = F.lit(silver_cfg.payment_mismatch_tolerance_brl).cast("decimal(12, 2)")

    result_df = (
        base_df.withColumn("has_orphan_customer", F.col("_cust_id").isNull())
        .drop("_cust_id")
        .withColumn(
            "has_unknown_status",
            F.coalesce(
                F.col("order_status").isNull()
                | ~F.col("order_status").isin(*silver_cfg.valid_order_statuses),
                F.lit(True),
            ),
        )
        .withColumn(
            "has_cast_error",
            F.coalesce(F.col("has_cast_error"), F.lit(False))
            | F.coalesce(F.col("_items_sum_overflow"), F.lit(False))
            | F.coalesce(F.col("_pay_sum_overflow"), F.lit(False)),
        )
        .withColumn(
            "customer_order_seq",
            F.when(has_cust_uid, F.row_number().over(w_cust)),
        )
        .withColumn(
            "_prev_purchase_ts",
            F.when(has_cust_uid, F.lag("order_purchase_ts").over(w_cust)),
        )
        .withColumn(
            "seconds_since_prev_order",
            F.when(
                F.col("_prev_purchase_ts").isNotNull() & F.col("order_purchase_ts").isNotNull(),
                F.unix_timestamp("order_purchase_ts") - F.unix_timestamp("_prev_purchase_ts"),
            ),
        )
        .withColumn(
            "is_same_day_split_order",
            F.coalesce(
                F.col("seconds_since_prev_order").isNotNull()
                & (F.col("seconds_since_prev_order") <= F.lit(silver_cfg.split_cart_seconds)),
                F.lit(False),
            ),
        )
        .withColumn(
            "is_true_repeat_order",
            F.coalesce(
                F.col("seconds_since_prev_order").isNotNull()
                & (F.col("seconds_since_prev_order") > F.lit(silver_cfg.split_cart_seconds)),
                F.lit(False),
            ),
        )
        .withColumn("item_count", F.coalesce(F.col("item_count"), F.lit(0)))
        .withColumn(
            "distinct_product_count",
            F.coalesce(F.col("distinct_product_count"), F.lit(0)),
        )
        .withColumn(
            "distinct_seller_count",
            F.coalesce(F.col("distinct_seller_count"), F.lit(0)),
        )
        .withColumn("items_price_total", F.coalesce(F.col("items_price_total"), zero_dec))
        .withColumn("items_freight_total", F.coalesce(F.col("items_freight_total"), zero_dec))
        .withColumn("order_gross_value", F.coalesce(F.col("order_gross_value"), zero_dec))
        .withColumn("payment_total", F.coalesce(F.col("payment_total"), zero_dec))
        .withColumn("payment_count", F.coalesce(F.col("payment_count"), F.lit(0)))
        .withColumn(
            "payment_vs_gross_diff",
            F.when(
                (F.col("item_count") > 0) & (F.col("payment_count") > 0),
                (F.col("payment_total") - F.col("order_gross_value")).try_cast("decimal(12, 2)"),
            ),
        )
        .withColumn(
            "has_payment_mismatch",
            F.coalesce(
                (F.col("item_count") > 0)
                & (F.col("payment_count") > 0)
                & (F.abs(F.col("payment_total") - F.col("order_gross_value")) > tolerance_dec),
                F.lit(False),
            ),
        )
        .withColumn(
            "is_installment_interest_overpay",
            F.coalesce(
                F.col("has_payment_mismatch")
                & (F.col("payment_total") > F.col("order_gross_value"))
                & (F.coalesce(F.col("max_installments"), F.lit(0)) > 1),
                F.lit(False),
            ),
        )
        .withColumn("has_payment_anomaly", F.coalesce(F.col("_pay_has_anomaly"), F.lit(False)))
        .withColumn("has_missing_seq_one", F.coalesce(F.col("_pay_missing_seq_one"), F.lit(False)))
        .withColumn(
            "processing_hours_purchase_to_carrier",
            F.when(
                F.col("order_carrier_ts").isNotNull()
                & F.col("order_purchase_ts").isNotNull()
                & (F.col("order_carrier_ts") >= F.col("order_purchase_ts")),
                F.round(
                    (F.unix_timestamp("order_carrier_ts") - F.unix_timestamp("order_purchase_ts"))
                    / 3600.0,
                    2,
                ),
            ),
        )
        .withColumn(
            "delivery_days_actual",
            F.when(
                F.col("order_delivered_ts").isNotNull()
                & F.col("order_purchase_ts").isNotNull()
                & (F.col("order_delivered_ts") >= F.col("order_purchase_ts")),
                F.datediff(F.to_date("order_delivered_ts"), F.to_date("order_purchase_ts")),
            ),
        )
        .withColumn(
            "delivery_delay_days",
            F.when(
                F.col("order_delivered_ts").isNotNull() & F.col("order_estimated_ts").isNotNull(),
                F.datediff(F.to_date("order_delivered_ts"), F.to_date("order_estimated_ts")),
            ),
        )
        .withColumn(
            "is_delivered_late",
            F.coalesce(
                (F.col("order_status") == "delivered")
                & F.col("delivery_delay_days").isNotNull()
                & (F.col("delivery_delay_days") > 0),
                F.lit(False),
            ),
        )
        .withColumn(
            "has_approved_lag",
            F.coalesce(
                (
                    F.col("order_carrier_ts").isNotNull()
                    & F.col("order_approved_ts").isNotNull()
                    & (F.col("order_carrier_ts") < F.col("order_approved_ts"))
                )
                | (
                    F.col("order_delivered_ts").isNotNull()
                    & F.col("order_approved_ts").isNotNull()
                    & (F.col("order_delivered_ts") < F.col("order_approved_ts"))
                ),
                F.lit(False),
            ),
        )
        .withColumn(
            "is_carrier_handoff_after_estimated",
            F.coalesce(
                F.col("order_carrier_ts").isNotNull()
                & F.col("order_estimated_ts").isNotNull()
                & (F.to_date("order_carrier_ts") > F.to_date("order_estimated_ts")),
                F.lit(False),
            ),
        )
        .withColumn(
            "has_timestamp_anomaly",
            F.coalesce(
                (
                    F.col("order_approved_ts").isNotNull()
                    & F.col("order_purchase_ts").isNotNull()
                    & (F.col("order_approved_ts") < F.col("order_purchase_ts"))
                )
                | (
                    F.col("order_carrier_ts").isNotNull()
                    & F.col("order_purchase_ts").isNotNull()
                    & (F.col("order_carrier_ts") < F.col("order_purchase_ts"))
                )
                | (
                    F.col("order_delivered_ts").isNotNull()
                    & F.col("order_purchase_ts").isNotNull()
                    & (F.col("order_delivered_ts") < F.col("order_purchase_ts"))
                )
                | (
                    F.col("order_delivered_ts").isNotNull()
                    & F.col("order_carrier_ts").isNotNull()
                    & (F.col("order_delivered_ts") < F.col("order_carrier_ts"))
                )
                | (
                    (F.col("order_status") == "delivered")
                    & (
                        F.col("order_delivered_ts").isNull()
                        | F.col("order_carrier_ts").isNull()
                        | F.col("order_approved_ts").isNull()
                    )
                )
                | ((F.col("order_status") == "canceled") & F.col("order_delivered_ts").isNotNull()),
                F.lit(False),
            ),
        )
        .withColumn(
            "is_complete_period",
            F.coalesce(
                F.col("order_purchase_ts").isNotNull()
                & (
                    F.col("order_purchase_ts")
                    >= F.lit(silver_cfg.stable_window_start).cast("timestamp")
                )
                & (
                    F.col("order_purchase_ts")
                    < F.lit(silver_cfg.stable_window_end).cast("timestamp")
                ),
                F.lit(False),
            ),
        )
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("has_orphan_customer"), F.lit("orphan_customer")),
                F.when(F.col("has_unknown_status"), F.lit("unknown_status")),
                F.when(~F.col("is_complete_period"), F.lit("boundary_sparse_period")),
                F.when(F.col("item_count") == 0, F.lit("no_order_items")),
                F.when(F.col("payment_count") == 0, F.lit("no_order_payments")),
                F.when(F.col("has_timestamp_anomaly"), F.lit("timestamp_anomaly")),
                F.when(F.col("has_approved_lag"), F.lit("approved_lag")),
                F.when(F.col("has_payment_mismatch"), F.lit("payment_mismatch")),
                F.when(F.col("has_payment_anomaly"), F.lit("payment_anomaly")),
                F.when(F.col("has_cast_error"), F.lit("cast_error")),
            ),
        )
        .select(
            "order_id",
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
            "has_geolocation_match",
            "has_orphan_customer",
            "order_status",
            "has_unknown_status",
            "order_purchase_ts",
            "order_approved_ts",
            "order_carrier_ts",
            "order_delivered_ts",
            "order_estimated_ts",
            "customer_order_seq",
            "seconds_since_prev_order",
            "is_same_day_split_order",
            "is_true_repeat_order",
            "item_count",
            "distinct_product_count",
            "distinct_seller_count",
            "items_price_total",
            "items_freight_total",
            "order_gross_value",
            "payment_total",
            "payment_count",
            "max_installments",
            "primary_payment_type",
            "payment_vs_gross_diff",
            "has_payment_mismatch",
            "is_installment_interest_overpay",
            "has_payment_anomaly",
            "has_missing_seq_one",
            "processing_hours_purchase_to_carrier",
            "delivery_days_actual",
            "delivery_delay_days",
            "is_delivered_late",
            "has_approved_lag",
            "is_carrier_handoff_after_estimated",
            "has_timestamp_anomaly",
            "is_complete_period",
            "has_cast_error",
            "data_caveat",
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
        orphan_cols=("has_orphan_customer",),
    )
    stats = SilverTableStats(
        table="orders",
        input_rows=orders_input_rows,
        corrupt_rows=orders_corrupt_rows,
        null_pk_quarantined=orders_null_pk_quarantined,
        duplicate_pk_dropped=max(
            0,
            orders_input_rows - orders_corrupt_rows - orders_null_pk_quarantined - output_rows,
        ),
        output_rows=output_rows,
        cast_error_rows=cast_error_rows,
        orphan_fk_rows=orphan_fk_rows,
        flagged_rows=flagged_rows,
        elapsed_s=time.monotonic() - t0,
    )
    log_table_stats(run_id, stats)
    return stats
