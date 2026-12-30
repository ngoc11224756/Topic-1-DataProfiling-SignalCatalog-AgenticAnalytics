"""PySpark integration tests for the Silver Clean Parquet pipeline."""

from __future__ import annotations

import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from src.common.config import Settings
from src.pipeline.bronze_ingest import CORRUPT_RECORD_COLUMN
from src.pipeline.silver import (
    QUARANTINE_PREFIX,
    SILVER_MANIFEST_NAME,
    SILVER_TABLES,
    run_silver,
)


def _write_table(
    spark: Any,
    bronze_dir: Path,
    table_name: str,
    columns: list[str],
    rows: list[tuple[str | None, ...]],
    include_corrupt_col: bool,
) -> None:
    from pyspark.sql.types import StringType, StructField, StructType

    cols = list(columns)
    data = list(rows)
    if include_corrupt_col and CORRUPT_RECORD_COLUMN not in cols:
        cols.append(CORRUPT_RECORD_COLUMN)
        data = [(*r, None) for r in data]

    cols.extend(["_source_file", "_dataset_version", "_ingested_at"])
    data = [(*r, f"{table_name}.csv", "test_v1", "2026-01-01T00:00:00Z") for r in data]
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    spark.createDataFrame(data, schema=schema).write.mode("overwrite").parquet(
        str(bronze_dir / table_name)
    )


def _write_synthetic_bronze(
    spark: Any,
    bronze_dir: Path,
    include_corrupt_col: bool = True,
) -> None:
    bronze_dir.mkdir(parents=True, exist_ok=True)

    # 1. geolocation: exact dup, Fernando de Noronha, out-of-Brazil (mixed & only-bad),
    # diacritics, HTML entity, garbage "* cidade", leading-zero zip "1003", unparseable lat.
    _write_table(
        spark,
        bronze_dir,
        "geolocation",
        [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ],
        [
            ("1003", "-23.5505", "-46.6333", "são paulo", "SP"),
            ("1003", "-23.5505", "-46.6333", "são paulo", "SP"),
            ("01003", "-23.5506", "-46.6334", "sao paulo", "SP"),
            ("01003", "45.0000", "-101.4000", "sao paulo", "SP"),
            ("01003", "BAD_LAT", "-46.6334", "sao paulo", "SP"),
            ("53990", "-3.8548", "-32.4233", "fernando de noronha", "PE"),
            ("88010", "-27.5954", "-48.5480", "florian&oacute;polis", "SC"),
            ("77777", "45.0000", "-101.4000", "* cidade", "XX"),
            ("87365", "-24.2800", "-53.0700", "4º centenário", "PR"),
            ("87365", "-24.2801", "-53.0701", "4o. centenario / PR", "PR"),
            ("30110", "-19.9200", "-43.9400", "belo horizonte", "MG"),
            ("30110", "-23.5505", "-46.6333", "belo horizonte", "SP"),
        ],
        include_corrupt_col=include_corrupt_col,
    )

    # 2. customers: leading-zero zip, orphan zip, repeat/split-cart customer, duplicate PK.
    _write_table(
        spark,
        bronze_dir,
        "customers",
        [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
        [
            ("c1", "u1", "1003", "são paulo", "sp"),
            ("c1", "u1", "1003", "são paulo", "sp"),  # duplicate PK
            ("c2", "u1", "01003", "sao paulo", "SP"),  # split-cart 5 min after o1
            ("c3", "u1", "99999", "sao paulo", "SP"),  # orphan zip + true repeat
            ("c4", "u2", "53990", "fernando de noronha", "PE"),
            ("c5", "u3", "88010", "florianopolis", "SC"),
            ("c6", "u4", "01003", "sao paulo", "SP"),
            ("c7", "u5", "01003", "sao paulo", "SP"),
            ("c8", "u6", "01003", "sao paulo", "SP"),
        ],
        include_corrupt_col=include_corrupt_col,
    )

    # 3. sellers: leading-zero zip, numeric garbage city, slash suffix city, orphan zip.
    _write_table(
        spark,
        bronze_dir,
        "sellers",
        [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ],
        [
            ("s1", "1003", "04482255", "sp"),
            ("s2", "99999", "rio de janeiro / rio de janeiro", "RJ"),
            ("s3", "01003", "vendas@creditparts.com.br", "RJ"),
            ("s4", "01003", "sao paulo - sp", "SP"),
            ("s5", "01003", "sp / sp", "SP"),
        ],
        include_corrupt_col=include_corrupt_col,
    )

    # 4. product_category_name_translation
    _write_table(
        spark,
        bronze_dir,
        "product_category_name_translation",
        ["product_category_name", "product_category_name_english"],
        [
            ("casa_conforto", "home_confort"),
            ("fashion_roupa_feminina", "fashio_female_clothing"),
            ("beleza_saude", "health_beauty"),
        ],
        include_corrupt_col=include_corrupt_col,
    )

    # 5. products: typo cols, typo EN cats, missing translations, null cat, zero/bad weight.
    _write_table(
        spark,
        bronze_dir,
        "products",
        [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
        [
            ("p1", "casa_conforto", "20", "100", "2", "500", "10", "5", "4"),
            ("p2", "fashion_roupa_feminina", "18", "80", "1", "0", "0", "5", "4"),
            ("p3", "pc_gamer", "25", "120", "3", "BAD_WT", "20", "10", "5"),
            (
                "p4",
                "portateis_cozinha_e_preparadores_de_alimentos",
                "30",
                "150",
                "1",
                "1000",
                "10",
                "10",
                "10",
            ),
            ("p5", None, None, None, None, "200", "5", "5", "5"),
            ("p6", "categoria_nova_pt", "10", "50", "1", "300", "10", "10", "10"),
        ],
        include_corrupt_col=include_corrupt_col,
    )

    # 6. orders: includes duplicate PK and optional _corrupt_record row.
    order_cols = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    order_rows: list[tuple[str | None, ...]] = [
        # o1: on-time delivered same day at 18:00 vs estimated 00:00 + multi-item/multi-pay
        (
            "o1",
            "c1",
            "delivered",
            "2018-06-01 10:00:00",
            "2018-06-01 10:15:00",
            "2018-06-02 10:00:00",
            "2018-06-10 18:00:00",
            "2018-06-10 00:00:00",
        ),
        # o1 duplicate PK
        (
            "o1",
            "c1",
            "delivered",
            "2018-06-01 10:00:00",
            "2018-06-01 10:15:00",
            "2018-06-02 10:00:00",
            "2018-06-10 18:00:00",
            "2018-06-10 00:00:00",
        ),
        # o2: split-cart 5 min after o1, delivered 1 day late
        (
            "o2",
            "c2",
            "delivered",
            "2018-06-01 10:05:00",
            "2018-06-01 10:20:00",
            "2018-06-02 12:00:00",
            "2018-06-11 08:00:00",
            "2018-06-10 00:00:00",
        ),
        # o3: true repeat order 10 days later, missing payment_sequential=1
        (
            "o3",
            "c3",
            "delivered",
            "2018-06-11 10:00:00",
            "2018-06-11 10:30:00",
            "2018-06-12 10:00:00",
            "2018-06-15 10:00:00",
            "2018-06-20 00:00:00",
        ),
        # o4: carrier < approved (approved lag, NOT timestamp anomaly)
        (
            "o4",
            "c4",
            "delivered",
            "2018-04-01 10:00:00",
            "2018-04-03 10:00:00",
            "2018-04-02 10:00:00",
            "2018-04-08 10:00:00",
            "2018-04-12 00:00:00",
        ),
        # o5: carrier > estimated (operational late handoff, NOT timestamp anomaly)
        (
            "o5",
            "c5",
            "delivered",
            "2018-04-01 10:00:00",
            "2018-04-01 11:00:00",
            "2018-04-12 10:00:00",
            "2018-04-15 10:00:00",
            "2018-04-10 00:00:00",
        ),
        # o6: carrier < purchase (TRUE timestamp anomaly)
        (
            "o6",
            "c6",
            "delivered",
            "2018-05-05 10:00:00",
            "2018-05-05 11:00:00",
            "2018-05-04 10:00:00",
            "2018-05-10 10:00:00",
            "2018-05-15 00:00:00",
        ),
        # o7: canceled order with delivered date (TRUE timestamp anomaly) + review on canceled
        (
            "o7",
            "c7",
            "canceled",
            "2018-05-10 10:00:00",
            "2018-05-10 11:00:00",
            "2018-05-11 10:00:00",
            "2018-05-15 10:00:00",
            "2018-05-20 00:00:00",
        ),
        # o8: out of stable window (2016)
        (
            "o8",
            "c8",
            "delivered",
            "2016-10-01 10:00:00",
            "2016-10-01 11:00:00",
            "2016-10-02 10:00:00",
            "2016-10-08 10:00:00",
            "2016-10-15 00:00:00",
        ),
        # o9: carrier < approved AND delivered < approved (TRUE timestamp_anomaly, NOT approval_logged_late)
        (
            "o9",
            "c6",
            "delivered",
            "2018-05-01 10:00:00",
            "2018-05-05 10:00:00",
            "2018-05-02 10:00:00",
            "2018-05-03 10:00:00",
            "2018-05-15 00:00:00",
        ),
        # o10: delivered missing approved_at (status_date_conflict, NOT timestamp_anomaly)
        (
            "o10",
            "c7",
            "delivered",
            "2018-05-12 10:00:00",
            None,
            "2018-05-13 10:00:00",
            "2018-05-16 10:00:00",
            "2018-05-20 00:00:00",
        ),
    ]
    if include_corrupt_col:
        order_cols_with_corrupt = [*order_cols, CORRUPT_RECORD_COLUMN]
        full_order_rows = [(*r, None) for r in order_rows]
        full_order_rows.append(
            ("o_bad", None, None, None, None, None, None, None, "o_bad,CORRUPT,LINE")
        )
        _write_table(
            spark,
            bronze_dir,
            "orders",
            order_cols_with_corrupt,
            full_order_rows,
            include_corrupt_col=True,
        )
    else:
        _write_table(
            spark,
            bronze_dir,
            "orders",
            order_cols,
            order_rows,
            include_corrupt_col=False,
        )

    # 7. order_items: multi-item o1, free shipping, 2020 shipping limit, negative price.
    _write_table(
        spark,
        bronze_dir,
        "order_items",
        [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ],
        [
            ("o1", "1", "p1", "s1", "2018-06-05 00:00:00", "100.00", "20.00"),
            ("o1", "2", "p2", "s1", "2018-06-05 00:00:00", "50.00", "0.00"),
            ("o2", "1", "p3", "s2", "2020-04-09 22:35:08", "80.00", "10.00"),
            ("o3", "1", "p4", "s2", "2018-06-15 00:00:00", "100.00", "20.00"),
            ("o4", "1", "p5", "s1", "2018-04-05 00:00:00", "-10.00", "5.00"),
        ],
        include_corrupt_col=include_corrupt_col,
    )

    # 8. order_payments: multi-pay o1, missing seq=1 on o3, voucher 0, not_defined, overpay.
    _write_table(
        spark,
        bronze_dir,
        "order_payments",
        [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ],
        [
            ("o1", "1", "credit_card", "6", "100.00"),
            ("o1", "2", "credit_card", "6", "85.00"),  # total 185 vs gross 170 -> interest overpay
            ("o2", "1", "voucher", "1", "0.00"),
            ("o3", "2", "boleto", "1", "120.00"),  # starts at seq=2
            ("o4", "1", "not_defined", "1", "50.00"),
        ],
        include_corrupt_col=include_corrupt_col,
    )

    # 9. order_reviews: same-day purchase, before purchase, before delivery, shared_review_id,
    # multi-review order, whitespace-only comment, pre/post 2018-05-01, canceled order review.
    _write_table(
        spark,
        bronze_dir,
        "order_reviews",
        [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ],
        [
            # Same day as o1 purchase (00:00 vs 10:00) -> NOT before purchase by DATE;
            # before delivered date 2018-06-10 -> review_before_delivery = True.
            ("r1", "o1", "5", "  \n  ", "Great!", "2018-06-01 00:00:00", "2018-06-02 10:00:00"),
            # Second newer review on o1
            ("r2", "o1", "4", "ok", "Updated", "2018-06-12 00:00:00", "2018-06-13 10:00:00"),
            # Shared review_id r_shared: valid on o2, borrowed before purchase on o3
            (
                "r_shared",
                "o2",
                "3",
                "null",
                "Split cart",
                "2018-06-05 00:00:00",
                "2018-06-06 10:00:00",
            ),
            (
                "r_shared",
                "o3",
                "3",
                "null",
                "Split cart",
                "2018-06-05 00:00:00",
                "2018-06-06 10:00:00",
            ),
            # Pre-2018-04-26 & on canceled order o7? Use o4 (2018-04-02) and o7 (canceled).
            ("r4", "o4", "2", None, "Late", "2018-04-02 00:00:00", "2018-04-03 10:00:00"),
            # Created before 2018-04-26 but answered on 2018-04-27 -> post-launch by answer_ts.
            ("r5", "o5", "4", "nice", "good", "2018-04-15 00:00:00", "2018-04-27 10:00:00"),
            ("r7", "o7", "1", "bad", "Canceled", "2018-05-12 00:00:00", "2018-05-13 10:00:00"),
        ],
        include_corrupt_col=include_corrupt_col,
    )


def test_run_silver_end_to_end_and_edge_cases(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    cfg = make_settings()
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    _write_synthetic_bronze(spark, bronze_dir, include_corrupt_col=True)

    report = run_silver(
        spark,
        dataset_version="test_v1",
        settings=cfg,
        bronze_base_uri=str(bronze_dir),
        silver_base_uri=str(silver_dir),
        run_id="silver_test_run",
    )

    assert set(report.tables.keys()) == set(SILVER_TABLES)

    # Quarantine & manifest written
    quarantine_df = spark.read.parquet(str(silver_dir / QUARANTINE_PREFIX / "orders"))
    assert quarantine_df.count() == 1
    manifest_row = spark.read.json(str(silver_dir / SILVER_MANIFEST_NAME)).collect()[0]
    assert manifest_row["run_id"] == "silver_test_run"
    tables_meta = json.loads(manifest_row["tables_json"])
    assert tables_meta["orders"]["corrupt_rows"] == 1
    assert tables_meta["orders"]["duplicate_pk_dropped"] == 1

    # dim_geolocation checks
    geo = {
        r["zip_code_prefix"]: r
        for r in spark.read.parquet(str(silver_dir / "dim_geolocation")).collect()
    }
    assert set(geo.keys()) == {"01003", "53990", "88010", "77777", "87365", "30110"}
    assert geo["01003"]["city"] == "sao paulo"
    assert geo["01003"]["city_norm"] == "saopaulo"
    assert geo["01003"]["outside_brazil_coord_count"] == 1
    assert geo["01003"]["has_cast_error"] is True
    assert geo["01003"]["has_wide_coord_spread"] is False
    assert geo["01003"]["has_multi_state_zip"] is False
    assert geo["53990"]["has_valid_coords"] is True  # Fernando de Noronha kept
    assert geo["88010"]["city"] == "florian&oacute;polis"
    assert geo["88010"]["city_norm"] == "florianopolis"
    assert geo["77777"]["has_valid_coords"] is False  # zip kept, bad coords nulled
    assert geo["77777"]["has_wide_coord_spread"] is False
    assert geo["77777"]["city"] is None
    assert geo["77777"]["city_norm"] is None
    assert geo["87365"]["city_norm"] == "4ocentenario"
    assert geo["30110"]["coord_spread_km"] > 50.0
    assert geo["30110"]["has_wide_coord_spread"] is True
    assert geo["30110"]["has_multi_state_zip"] is True
    assert "wide_coord_spread" in geo["30110"]["data_caveat"]
    assert "multi_state_zip" in geo["30110"]["data_caveat"]

    # customers checks
    cust_df = spark.read.parquet(str(silver_dir / "customers"))
    assert "_geo_zip" not in cust_df.columns
    assert "_geo_state" not in cust_df.columns
    cust = {r["customer_id"]: r for r in cust_df.collect()}
    assert len(cust) == 8  # c1 deduped
    assert cust["c1"]["customer_zip_code_prefix"] == "01003"
    assert cust["c1"]["customer_city"] == "são paulo"
    assert cust["c1"]["customer_city_norm"] == "saopaulo"
    assert cust["c1"]["has_geolocation_match"] is True
    assert cust["c1"]["has_state_zip_mismatch"] is False
    assert cust["c3"]["has_geolocation_match"] is False
    assert cust["c3"]["has_state_zip_mismatch"] is False

    # sellers checks
    sellers_df = spark.read.parquet(str(silver_dir / "sellers"))
    assert "_geo_zip" not in sellers_df.columns
    assert "_geo_state" not in sellers_df.columns
    sellers = {r["seller_id"]: r for r in sellers_df.collect()}
    assert sellers["s1"]["seller_zip_code_prefix"] == "01003"
    assert sellers["s1"]["seller_city"] == "04482255"
    assert sellers["s1"]["seller_city_norm"] is None
    assert sellers["s1"]["has_invalid_city"] is True
    assert sellers["s1"]["has_state_zip_mismatch"] is False
    assert sellers["s2"]["seller_city"] == "rio de janeiro / rio de janeiro"
    assert sellers["s2"]["seller_city_norm"] == "riodejaneiro"
    assert sellers["s2"]["has_geolocation_match"] is False
    assert sellers["s2"]["has_state_zip_mismatch"] is False
    assert sellers["s3"]["seller_city_norm"] is None
    assert sellers["s3"]["has_invalid_city"] is True
    assert sellers["s3"]["has_state_zip_mismatch"] is True
    assert "state_zip_mismatch" in sellers["s3"]["data_caveat"]
    assert sellers["s4"]["seller_city_norm"] == "saopaulo"
    assert sellers["s4"]["has_invalid_city"] is False
    assert sellers["s4"]["has_state_zip_mismatch"] is False
    assert sellers["s5"]["seller_city_norm"] is None
    assert sellers["s5"]["has_invalid_city"] is True
    assert sellers["s5"]["has_state_zip_mismatch"] is False

    # products checks
    prods = {r["product_id"]: r for r in spark.read.parquet(str(silver_dir / "products")).collect()}
    assert prods["p1"]["product_category_name_en"] == "home_comfort"
    assert prods["p1"]["product_name_length"] == 20
    assert prods["p1"]["product_volume_cm3"] == 200
    assert prods["p2"]["product_category_name_en"] == "fashion_female_clothing"
    assert prods["p2"]["product_weight_g"] is None
    assert prods["p2"]["product_length_cm"] is None
    assert prods["p2"]["has_invalid_weight"] is True
    assert prods["p2"]["has_missing_dimensions"] is True
    assert prods["p3"]["product_category_name_en"] == "pc_gamer"
    assert prods["p3"]["has_cast_error"] is True
    assert prods["p4"]["product_category_name_en"] == "portable_kitchen_and_food_preparers"
    assert prods["p5"]["product_category_name_pt"] is None
    assert prods["p5"]["product_category_name_en"] is None
    assert prods["p5"]["is_category_missing"] is True
    assert prods["p6"]["has_untranslated_category"] is True
    assert prods["p6"]["product_category_name_en"] == "categoria_nova_pt"

    # order_items checks
    items = {
        (r["order_id"], r["order_item_id"]): r
        for r in spark.read.parquet(str(silver_dir / "order_items")).collect()
    }
    assert items[("o1", 2)]["is_free_shipping"] is True
    assert items[("o1", 1)]["freight_to_price_ratio"] == Decimal("0.2000")
    assert items[("o2", 1)]["shipping_limit_date"] is None
    assert items[("o2", 1)]["has_invalid_shipping_limit"] is True
    assert items[("o4", 1)]["has_negative_amount"] is True

    # order_payments checks
    pays = {
        (r["order_id"], r["payment_sequential"]): r
        for r in spark.read.parquet(str(silver_dir / "order_payments")).collect()
    }
    assert pays[("o2", 1)]["is_zero_value_voucher"] is True
    assert pays[("o2", 1)]["has_payment_anomaly"] is False
    assert pays[("o3", 2)]["is_primary_payment"] is True
    assert pays[("o3", 2)]["has_missing_seq_one"] is True
    assert pays[("o4", 1)]["has_payment_anomaly"] is True

    # order_reviews checks
    revs = {
        (r["review_id"], r["order_id"]): r
        for r in spark.read.parquet(str(silver_dir / "order_reviews")).collect()
    }
    assert revs[("r1", "o1")]["review_comment_title"] is None
    assert revs[("r1", "o1")]["had_hidden_missing_text"] is True
    assert revs[("r1", "o1")]["has_review_before_purchase"] is False
    assert revs[("r1", "o1")]["is_reviewed_before_delivery"] is True
    assert revs[("r1", "o1")]["has_multiple_reviews"] is True
    assert revs[("r1", "o1")]["is_latest_order_review"] is False
    assert revs[("r2", "o1")]["is_latest_order_review"] is True
    assert revs[("r_shared", "o2")]["is_borrowed_shared_review"] is False
    assert revs[("r_shared", "o2")]["is_latest_order_review"] is True
    assert revs[("r_shared", "o3")]["is_borrowed_shared_review"] is True
    assert revs[("r_shared", "o3")]["is_latest_order_review"] is False
    assert revs[("r_shared", "o3")]["review_comment_title"] is None
    assert revs[("r4", "o4")]["is_post_title_form_launch"] is False
    assert revs[("r5", "o5")]["is_post_title_form_launch"] is True
    assert revs[("r2", "o1")]["is_post_title_form_launch"] is True
    assert revs[("r7", "o7")]["is_delivered_order_review"] is False

    # orders checks (no fan-out, M2 mutually exclusive flags, date-based lateness)
    orders_df = spark.read.parquet(str(silver_dir / "orders"))
    assert "order_review_score" not in orders_df.columns
    assert "is_same_day_split_order" not in orders_df.columns
    assert "is_true_repeat_order" not in orders_df.columns
    assert "has_approved_lag" not in orders_df.columns
    assert "customer_city_norm" in orders_df.columns
    orders = {r["order_id"]: r for r in orders_df.collect()}
    assert len(orders) == 10  # o1 deduped, o_bad quarantined
    assert orders["o1"]["items_price_total"] == Decimal("150.00")
    assert orders["o1"]["order_gross_value"] == Decimal("170.00")
    assert orders["o1"]["payment_total"] == Decimal("185.00")
    assert orders["o1"]["has_payment_mismatch"] is False
    assert orders["o1"]["is_installment_interest_overpay"] is True
    assert orders["o1"]["is_delivered_late"] is False  # same calendar day
    assert orders["o1"]["customer_city"] == "são paulo"
    assert orders["o1"]["customer_city_norm"] == "saopaulo"
    assert orders["o2"]["is_delivered_late"] is True
    assert orders["o2"]["delivery_delay_days"] == 1
    assert orders["o2"]["seconds_since_prev_order"] == 300
    assert orders["o2"]["has_payment_mismatch"] is True  # underpaid 0 vs 90
    assert orders["o2"]["is_installment_interest_overpay"] is False
    assert orders["o3"]["has_missing_seq_one"] is True
    assert orders["o4"]["is_approval_logged_late"] is True
    assert orders["o4"]["has_timestamp_anomaly"] is False
    assert orders["o4"]["has_status_date_conflict"] is False
    assert orders["o4"]["is_installment_interest_overpay"] is False
    assert orders["o4"]["has_payment_mismatch"] is True
    assert orders["o5"]["is_carrier_handoff_after_estimated"] is True
    assert orders["o5"]["has_timestamp_anomaly"] is False
    assert orders["o6"]["has_timestamp_anomaly"] is True
    assert orders["o6"]["is_approval_logged_late"] is False
    assert orders["o7"]["has_status_date_conflict"] is True
    assert orders["o7"]["has_timestamp_anomaly"] is False
    assert orders["o8"]["is_complete_period"] is False
    assert orders["o9"]["has_timestamp_anomaly"] is True
    assert orders["o9"]["is_approval_logged_late"] is False
    assert orders["o10"]["has_status_date_conflict"] is True
    assert orders["o10"]["has_timestamp_anomaly"] is False

    # Idempotency check: re-running yields identical row counts
    second_report = run_silver(
        spark,
        dataset_version="test_v1",
        settings=cfg,
        bronze_base_uri=str(bronze_dir),
        silver_base_uri=str(silver_dir),
        run_id="silver_test_run_2",
    )
    assert second_report.row_counts == report.row_counts


def test_run_silver_without_corrupt_column_backwards_compat(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    cfg = make_settings()
    bronze_dir = tmp_path / "bronze_legacy"
    silver_dir = tmp_path / "silver_legacy"
    _write_synthetic_bronze(spark, bronze_dir, include_corrupt_col=False)

    report = run_silver(
        spark,
        dataset_version="test_v1",
        settings=cfg,
        bronze_base_uri=str(bronze_dir),
        silver_base_uri=str(silver_dir),
    )
    assert all(s.corrupt_rows == 0 for s in report.tables.values())
    assert report.tables["orders"].output_rows == 10


def test_run_silver_on_corrupt_fail_raises(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    cfg = make_settings()
    bronze_dir = tmp_path / "bronze_fail"
    silver_dir = tmp_path / "silver_fail"
    _write_synthetic_bronze(spark, bronze_dir, include_corrupt_col=True)

    with pytest.raises(ValueError, match="corrupt Bronze record"):
        run_silver(
            spark,
            dataset_version="test_v1",
            settings=cfg,
            bronze_base_uri=str(bronze_dir),
            silver_base_uri=str(silver_dir),
            on_corrupt="fail",
        )


def test_run_silver_quarantines_null_pk_and_flags_orphan_fks(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    cfg = make_settings()
    bronze_dir = tmp_path / "bronze_null_pk"
    silver_dir = tmp_path / "silver_null_pk"
    _write_synthetic_bronze(spark, bronze_dir, include_corrupt_col=False)

    # Inject 2 NULL-PK rows + 1 orphan-customer row into orders, and 1 orphan item row.
    orders_schema = spark.read.parquet(str(bronze_dir / "orders")).schema
    extra_orders = spark.createDataFrame(
        [
            (
                None,
                "c1",
                "delivered",
                "2018-06-01 10:00:00",
                None,
                None,
                None,
                None,
                "o.csv",
                "test_v1",
                "2026-01-01T00:00:00Z",
            ),
            (
                "   ",
                "c2",
                "delivered",
                "2018-06-01 10:00:00",
                None,
                None,
                None,
                None,
                "o.csv",
                "test_v1",
                "2026-01-01T00:00:00Z",
            ),
            (
                "o_orphan_cust",
                "c_missing",
                "mystery_status",
                "2018-06-01 10:00:00",
                "2018-05-31 10:00:00",
                None,
                "2018-05-30 10:00:00",
                None,
                "o.csv",
                "test_v1",
                "2026-01-01T00:00:00Z",
            ),
        ],
        schema=orders_schema,
    )
    extra_orders.write.mode("append").parquet(str(bronze_dir / "orders"))

    items_schema = spark.read.parquet(str(bronze_dir / "order_items")).schema
    extra_items = spark.createDataFrame(
        [
            (
                "o_missing",
                "1",
                "p_missing",
                "s_missing",
                "2099-01-01 00:00:00",
                "0.00",
                "10.00",
                "i.csv",
                "test_v1",
                "2026-01-01T00:00:00Z",
            ),
        ],
        schema=items_schema,
    )
    extra_items.write.mode("append").parquet(str(bronze_dir / "order_items"))

    report = run_silver(
        spark,
        dataset_version="test_v1",
        settings=cfg,
        bronze_base_uri=str(bronze_dir),
        silver_base_uri=str(silver_dir),
    )

    assert report.tables["orders"].null_pk_quarantined == 2
    assert report.tables["orders"].orphan_fk_rows == 1
    null_pk_q = spark.read.parquet(str(silver_dir / QUARANTINE_PREFIX / "orders_null_pk"))
    assert null_pk_q.count() == 2

    orders = {r["order_id"]: r for r in spark.read.parquet(str(silver_dir / "orders")).collect()}
    assert None not in orders
    assert orders["o_orphan_cust"]["has_orphan_customer"] is True
    assert orders["o_orphan_cust"]["has_unknown_status"] is True
    assert orders["o_orphan_cust"]["has_timestamp_anomaly"] is True

    items = {
        (r["order_id"], r["order_item_id"]): r
        for r in spark.read.parquet(str(silver_dir / "order_items")).collect()
    }
    orphan_item = items[("o_missing", 1)]
    assert orphan_item["has_orphan_order"] is True
    assert orphan_item["has_orphan_product"] is True
    assert orphan_item["has_orphan_seller"] is True
    assert orphan_item["has_zero_price"] is True
    assert orphan_item["has_invalid_shipping_limit"] is True
    assert orphan_item["shipping_limit_date"] is None


def test_run_silver_schema_contract_violation_raises(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    cfg = make_settings()
    bronze_dir = tmp_path / "bronze_bad_schema"
    silver_dir = tmp_path / "silver_bad_schema"
    _write_synthetic_bronze(spark, bronze_dir, include_corrupt_col=False)

    # Drop a required column from geolocation (materialize before overwriting same path)
    geo_df = spark.read.parquet(str(bronze_dir / "geolocation")).drop("geolocation_lat")
    geo_rows = geo_df.collect()
    spark.createDataFrame(geo_rows, schema=geo_df.schema).write.mode("overwrite").parquet(
        str(bronze_dir / "geolocation")
    )

    with pytest.raises(ValueError, match="Schema contract violation"):
        run_silver(
            spark,
            dataset_version="test_v1",
            settings=cfg,
            bronze_base_uri=str(bronze_dir),
            silver_base_uri=str(silver_dir),
        )


def test_run_silver_dq_lifecycle_tracks_running_to_failed_on_crash(
    spark: Any,
    tmp_path: Path,
    make_settings: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.common import db
    from src.pipeline.silver import dq_logging

    cfg = make_settings()
    bronze_dir = tmp_path / "bronze_dq_crash"
    silver_dir = tmp_path / "silver_dq_crash"
    _write_synthetic_bronze(spark, bronze_dir, include_corrupt_col=True)

    events: list[tuple[str, dict[str, Any]]] = []

    def _fake_start(**kw: Any) -> None:
        events.append(("start", kw))

    def _fake_complete(**kw: Any) -> int:
        events.append(("complete", kw))
        return len(kw.get("checks", ()))

    monkeypatch.setattr(dq_logging, "start_pipeline_run", _fake_start)
    monkeypatch.setattr(db, "complete_pipeline_run", _fake_complete)

    with pytest.raises(ValueError, match="corrupt Bronze record"):
        run_silver(
            spark,
            dataset_version="test_v1",
            settings=cfg,
            bronze_base_uri=str(bronze_dir),
            silver_base_uri=str(silver_dir),
            on_corrupt="fail",
            log_dq=True,
            run_id="silver_crash_test",
        )

    assert [name for name, _ in events] == ["start", "complete"]
    assert events[0][1]["run_id"] == "silver_crash_test"
    completion = events[1][1]
    assert completion["run_id"] == "silver_crash_test"
    assert completion["status"] == "FAILED"
    assert "ValueError" in completion["notes"]
    completed_tables = {str(chk["target_table"]) for chk in completion["checks"]}
    assert {
        "silver.dim_geolocation",
        "silver.customers",
        "silver.sellers",
        "silver.products",
    }.issubset(completed_tables)
