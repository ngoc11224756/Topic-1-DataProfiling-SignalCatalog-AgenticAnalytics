"""Silver dimension table transforms: dim_geolocation, customers, sellers, products."""

from __future__ import annotations

import time
from itertools import chain
from typing import TYPE_CHECKING

from src.pipeline.silver.config import SilverConfig, SilverTableStats
from src.pipeline.silver.helpers import (
    add_lineage,
    clean_nullable_string,
    concat_caveats,
    dedup_by_pk,
    log_table_stats,
    normalize_city,
    normalize_zip,
    quarantine_null_pk,
    read_bronze_clean,
    write_and_measure,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

GEOLOCATION_REQUIRED_COLS = (
    "geolocation_zip_code_prefix",
    "geolocation_lat",
    "geolocation_lng",
    "geolocation_city",
    "geolocation_state",
)
CUSTOMERS_REQUIRED_COLS = (
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state",
)
SELLERS_REQUIRED_COLS = (
    "seller_id",
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state",
)
PRODUCTS_REQUIRED_COLS = (
    "product_id",
    "product_category_name",
    "product_name_lenght",
    "product_description_lenght",
    "product_photos_qty",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm",
)
TRANSLATION_REQUIRED_COLS = (
    "product_category_name",
    "product_category_name_english",
)


def build_dim_geolocation(
    spark: SparkSession,
    bronze_uri: str,
    quarantine_uri: str,
    null_pk_quarantine_uri: str,
    output_uri: str,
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
        "geolocation",
        bronze_uri,
        quarantine_uri,
        silver_cfg.on_corrupt,
        GEOLOCATION_REQUIRED_COLS,
    )

    zip_clean, has_invalid_zip = normalize_zip("geolocation_zip_code_prefix")
    city_norm, _ = normalize_city("geolocation_city", strip_state_suffix=True)
    lat_str = clean_nullable_string("geolocation_lat")
    lng_str = clean_nullable_string("geolocation_lng")
    lat_raw = lat_str.try_cast("double")
    lng_raw = lng_str.try_cast("double")
    has_cast_error = F.coalesce(
        (lat_str.isNotNull() & lat_raw.isNull()) | (lng_str.isNotNull() & lng_raw.isNull()),
        F.lit(False),
    )
    in_brazil = F.coalesce(
        lat_raw.between(silver_cfg.brazil_lat_min, silver_cfg.brazil_lat_max)
        & lng_raw.between(silver_cfg.brazil_lng_min, silver_cfg.brazil_lng_max),
        F.lit(False),
    )
    outside_brazil = F.coalesce(
        lat_raw.isNotNull() & lng_raw.isNotNull() & ~in_brazil,
        F.lit(False),
    )

    # Normalize & trim BEFORE deduplication so whitespace/casing/leading-zero duplicates
    # do not bias median coordinates or mode city counts.
    normalized_df = raw_df.select(
        zip_clean.alias("zip_code_prefix"),
        has_invalid_zip.alias("has_invalid_zip"),
        lat_raw.alias("lat_raw"),
        lng_raw.alias("lng_raw"),
        F.when(in_brazil, lat_raw).alias("valid_lat"),
        F.when(in_brazil, lng_raw).alias("valid_lng"),
        in_brazil.alias("in_brazil"),
        outside_brazil.alias("outside_brazil"),
        city_norm.alias("city_norm"),
        F.upper(clean_nullable_string("geolocation_state")).alias("state_norm"),
        has_cast_error.alias("has_cast_error"),
    )

    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        normalized_df,
        "dim_geolocation",
        ["zip_code_prefix"],
        null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )

    typed_df = valid_pk_df.dropDuplicates(
        [
            "zip_code_prefix",
            "lat_raw",
            "lng_raw",
            "city_norm",
            "state_norm",
        ]
    )

    w_mode = Window.partitionBy("zip_code_prefix").orderBy(
        F.col("city_norm").isNull().asc(),
        F.col("_cnt").desc(),
        F.col("city_norm").asc_nulls_last(),
        F.col("state_norm").asc_nulls_last(),
    )
    mode_df = (
        typed_df.groupBy("zip_code_prefix", "city_norm", "state_norm")
        .agg(F.count("*").alias("_cnt"))
        .withColumn("_rn", F.row_number().over(w_mode))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("zip_code_prefix").alias("_mode_zip"),
            F.col("city_norm").alias("city"),
            F.col("state_norm").alias("state"),
        )
    )

    agg_df = typed_df.groupBy("zip_code_prefix").agg(
        F.percentile_approx(F.col("valid_lat"), 0.5).alias("lat"),
        F.percentile_approx(F.col("valid_lng"), 0.5).alias("lng"),
        F.count("*").cast("int").alias("raw_coord_count"),
        F.sum(F.col("in_brazil").cast("int")).cast("int").alias("valid_coord_count"),
        F.sum(F.col("outside_brazil").cast("int")).cast("int").alias("outside_brazil_coord_count"),
        F.coalesce(F.max(F.col("has_cast_error").cast("int")) > 0, F.lit(False)).alias(
            "has_cast_error"
        ),
        F.coalesce(F.max(F.col("has_invalid_zip").cast("int")) > 0, F.lit(False)).alias(
            "has_invalid_zip"
        ),
    )

    result_df = (
        agg_df.join(mode_df, agg_df["zip_code_prefix"] == mode_df["_mode_zip"], "left")
        .drop("_mode_zip")
        .withColumn("has_valid_coords", F.col("lat").isNotNull() & F.col("lng").isNotNull())
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(~F.col("has_valid_coords"), F.lit("no_valid_brazil_coords")),
                F.when(
                    F.col("has_valid_coords") & (F.col("outside_brazil_coord_count") > 0),
                    F.lit("partial_outside_brazil_coords"),
                ),
                F.when(F.col("has_invalid_zip"), F.lit("invalid_zip")),
                F.when(F.col("has_cast_error"), F.lit("cast_error")),
            ),
        )
        .select(
            "zip_code_prefix",
            "lat",
            "lng",
            "city",
            "state",
            "raw_coord_count",
            "valid_coord_count",
            "outside_brazil_coord_count",
            "has_valid_coords",
            "has_invalid_zip",
            "has_cast_error",
            "data_caveat",
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
    )
    stats = SilverTableStats(
        table="dim_geolocation",
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        duplicate_pk_dropped=0,
        output_rows=output_rows,
        cast_error_rows=cast_error_rows,
        orphan_fk_rows=orphan_fk_rows,
        flagged_rows=flagged_rows,
        elapsed_s=time.monotonic() - t0,
    )
    log_table_stats(run_id, stats)
    return stats


def build_customers(
    spark: SparkSession,
    bronze_uri: str,
    quarantine_uri: str,
    null_pk_quarantine_uri: str,
    output_uri: str,
    geo_zip_lookup: DataFrame,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
    silver_cfg: SilverConfig,
) -> SilverTableStats:
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "customers",
        bronze_uri,
        quarantine_uri,
        silver_cfg.on_corrupt,
        CUSTOMERS_REQUIRED_COLS,
    )

    zip_clean, has_invalid_zip = normalize_zip("customer_zip_code_prefix")
    city_clean, has_invalid_city = normalize_city("customer_city", strip_state_suffix=True)

    select_exprs = [
        clean_nullable_string("customer_id").alias("customer_id"),
        clean_nullable_string("customer_unique_id").alias("customer_unique_id"),
        zip_clean.alias("customer_zip_code_prefix"),
        clean_nullable_string("customer_city").alias("customer_city_raw"),
        city_clean.alias("customer_city"),
        F.upper(clean_nullable_string("customer_state")).alias("customer_state"),
        has_invalid_zip.alias("has_invalid_zip"),
        has_invalid_city.alias("has_invalid_city"),
    ]
    if "_ingested_at" in raw_df.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_df.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "customers",
        ["customer_id"],
        null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )
    dedup_df = dedup_by_pk(
        valid_pk_df,
        ["customer_id"],
        [
            F.col("customer_unique_id").asc_nulls_last(),
            F.col("customer_zip_code_prefix").asc_nulls_last(),
        ],
    )

    result_df = (
        dedup_df.join(
            F.broadcast(geo_zip_lookup),
            dedup_df["customer_zip_code_prefix"] == geo_zip_lookup["_geo_zip"],
            "left",
        )
        .withColumn("has_geolocation_match", F.col("_geo_zip").isNotNull())
        .withColumn("has_orphan_zip", ~F.col("has_geolocation_match"))
        .drop("_geo_zip")
        .withColumn("has_cast_error", F.lit(False))
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("has_orphan_zip"), F.lit("orphan_zip_code")),
                F.when(F.col("has_invalid_zip"), F.lit("invalid_zip")),
                F.when(F.col("has_invalid_city"), F.lit("invalid_city")),
            ),
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
        orphan_cols=("has_orphan_zip",),
    )
    stats = SilverTableStats(
        table="customers",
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


def build_sellers(
    spark: SparkSession,
    bronze_uri: str,
    quarantine_uri: str,
    null_pk_quarantine_uri: str,
    output_uri: str,
    geo_zip_lookup: DataFrame,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
    silver_cfg: SilverConfig,
) -> SilverTableStats:
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "sellers",
        bronze_uri,
        quarantine_uri,
        silver_cfg.on_corrupt,
        SELLERS_REQUIRED_COLS,
    )

    zip_clean, has_invalid_zip = normalize_zip("seller_zip_code_prefix")
    city_clean, has_invalid_city = normalize_city("seller_city", strip_state_suffix=True)

    select_exprs = [
        clean_nullable_string("seller_id").alias("seller_id"),
        zip_clean.alias("seller_zip_code_prefix"),
        clean_nullable_string("seller_city").alias("seller_city_raw"),
        city_clean.alias("seller_city"),
        F.upper(clean_nullable_string("seller_state")).alias("seller_state"),
        has_invalid_zip.alias("has_invalid_zip"),
        has_invalid_city.alias("has_invalid_city"),
    ]
    if "_ingested_at" in raw_df.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_df.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "sellers",
        ["seller_id"],
        null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )
    dedup_df = dedup_by_pk(
        valid_pk_df,
        ["seller_id"],
        [F.col("seller_zip_code_prefix").asc_nulls_last()],
    )

    result_df = (
        dedup_df.join(
            F.broadcast(geo_zip_lookup),
            dedup_df["seller_zip_code_prefix"] == geo_zip_lookup["_geo_zip"],
            "left",
        )
        .withColumn("has_geolocation_match", F.col("_geo_zip").isNotNull())
        .withColumn("has_orphan_zip", ~F.col("has_geolocation_match"))
        .drop("_geo_zip")
        .withColumn("has_cast_error", F.lit(False))
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("has_orphan_zip"), F.lit("orphan_zip_code")),
                F.when(F.col("has_invalid_zip"), F.lit("invalid_zip")),
                F.when(F.col("has_invalid_city"), F.lit("invalid_city")),
            ),
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
        orphan_cols=("has_orphan_zip",),
    )
    stats = SilverTableStats(
        table="sellers",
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


def build_products(
    spark: SparkSession,
    products_bronze_uri: str,
    products_quarantine_uri: str,
    products_null_pk_quarantine_uri: str,
    tr_bronze_uri: str,
    tr_quarantine_uri: str,
    output_uri: str,
    dataset_version: str,
    run_id: str,
    processed_at_iso: str,
    silver_cfg: SilverConfig,
) -> SilverTableStats:
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    raw_products, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "products",
        products_bronze_uri,
        products_quarantine_uri,
        silver_cfg.on_corrupt,
        PRODUCTS_REQUIRED_COLS,
    )
    raw_tr, _, _ = read_bronze_clean(
        spark,
        "product_category_name_translation",
        tr_bronze_uri,
        tr_quarantine_uri,
        silver_cfg.on_corrupt,
        TRANSLATION_REQUIRED_COLS,
    )

    tr_clean = dedup_by_pk(
        raw_tr.select(
            F.lower(clean_nullable_string("product_category_name")).alias("tr_cat_pt"),
            F.lower(clean_nullable_string("product_category_name_english")).alias("tr_cat_en"),
        ).filter(F.col("tr_cat_pt").isNotNull()),
        ["tr_cat_pt"],
        [F.col("tr_cat_en").asc_nulls_last()],
    )
    extra_tr_df = spark.createDataFrame(
        list(silver_cfg.extra_category_translations),
        ["tr_cat_pt", "tr_cat_en"],
    )
    missing_extras = extra_tr_df.join(tr_clean.select("tr_cat_pt"), "tr_cat_pt", "left_anti")

    typo_map_expr = F.create_map(
        *[F.lit(item) for item in chain.from_iterable(silver_cfg.category_en_typo_fixes.items())]
    )
    full_tr = tr_clean.unionByName(missing_extras).select(
        F.col("tr_cat_pt"),
        F.coalesce(typo_map_expr[F.col("tr_cat_en")], F.col("tr_cat_en")).alias("tr_cat_en"),
    )

    cat_pt_clean = F.lower(clean_nullable_string("product_category_name"))
    name_len_str = clean_nullable_string("product_name_lenght")
    desc_len_str = clean_nullable_string("product_description_lenght")
    photos_str = clean_nullable_string("product_photos_qty")
    weight_str = clean_nullable_string("product_weight_g")
    length_str = clean_nullable_string("product_length_cm")
    height_str = clean_nullable_string("product_height_cm")
    width_str = clean_nullable_string("product_width_cm")

    name_len = name_len_str.try_cast("int")
    desc_len = desc_len_str.try_cast("int")
    photos_qty = photos_str.try_cast("int")
    weight_raw = weight_str.try_cast("int")
    length_raw = length_str.try_cast("int")
    height_raw = height_str.try_cast("int")
    width_raw = width_str.try_cast("int")

    has_cast_error = F.coalesce(
        (name_len_str.isNotNull() & name_len.isNull())
        | (desc_len_str.isNotNull() & desc_len.isNull())
        | (photos_str.isNotNull() & photos_qty.isNull())
        | (weight_str.isNotNull() & weight_raw.isNull())
        | (length_str.isNotNull() & length_raw.isNull())
        | (height_str.isNotNull() & height_raw.isNull())
        | (width_str.isNotNull() & width_raw.isNull()),
        F.lit(False),
    )

    select_exprs = [
        clean_nullable_string("product_id").alias("product_id"),
        cat_pt_clean.alias("_cat_pt_clean"),
        name_len.alias("product_name_length"),
        desc_len.alias("product_description_length"),
        photos_qty.alias("product_photos_qty"),
        weight_raw.alias("_weight_raw"),
        length_raw.alias("_length_raw"),
        height_raw.alias("_height_raw"),
        width_raw.alias("_width_raw"),
        has_cast_error.alias("has_cast_error"),
    ]
    if "_ingested_at" in raw_products.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_products.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "products",
        ["product_id"],
        products_null_pk_quarantine_uri,
        silver_cfg.on_corrupt,
    )
    dedup_df = dedup_by_pk(
        valid_pk_df,
        ["product_id"],
        [F.col("_cat_pt_clean").asc_nulls_last()],
    )

    has_invalid_weight = F.col("_weight_raw").isNull() | (F.col("_weight_raw") <= 0)
    has_missing_dims = (
        F.col("_length_raw").isNull()
        | F.col("_height_raw").isNull()
        | F.col("_width_raw").isNull()
        | (F.col("_length_raw") <= 0)
        | (F.col("_height_raw") <= 0)
        | (F.col("_width_raw") <= 0)
    )

    result_df = (
        dedup_df.join(
            F.broadcast(full_tr),
            dedup_df["_cat_pt_clean"] == full_tr["tr_cat_pt"],
            "left",
        )
        .withColumn("is_missing_category", F.col("_cat_pt_clean").isNull())
        .withColumn(
            "has_untranslated_category",
            F.col("_cat_pt_clean").isNotNull() & F.col("tr_cat_en").isNull(),
        )
        .withColumn(
            "product_category_name_pt",
            F.coalesce(F.col("_cat_pt_clean"), F.lit("unknown")),
        )
        .withColumn(
            "product_category_name_en",
            F.coalesce(F.col("tr_cat_en"), F.col("_cat_pt_clean"), F.lit("unknown")),
        )
        .withColumn("has_invalid_weight", has_invalid_weight)
        .withColumn(
            "product_weight_g",
            F.when(F.col("_weight_raw") > 0, F.col("_weight_raw")),
        )
        .withColumn(
            "product_length_cm",
            F.when(F.col("_length_raw") > 0, F.col("_length_raw")),
        )
        .withColumn(
            "product_height_cm",
            F.when(F.col("_height_raw") > 0, F.col("_height_raw")),
        )
        .withColumn(
            "product_width_cm",
            F.when(F.col("_width_raw") > 0, F.col("_width_raw")),
        )
        .withColumn("has_missing_dimensions", has_missing_dims)
        .withColumn(
            "product_volume_cm3",
            F.when(
                ~has_missing_dims,
                (
                    F.col("product_length_cm").try_cast("bigint")
                    * F.col("product_height_cm").try_cast("bigint")
                    * F.col("product_width_cm").try_cast("bigint")
                ).try_cast("bigint"),
            ),
        )
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("is_missing_category"), F.lit("missing_category")),
                F.when(F.col("has_untranslated_category"), F.lit("untranslated_category")),
                F.when(F.col("has_invalid_weight"), F.lit("invalid_weight")),
                F.when(F.col("has_missing_dimensions"), F.lit("missing_dimensions")),
                F.when(F.col("has_cast_error"), F.lit("cast_error")),
            ),
        )
        .select(
            "product_id",
            "product_category_name_pt",
            "product_category_name_en",
            "product_name_length",
            "product_description_length",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "product_volume_cm3",
            "is_missing_category",
            "has_untranslated_category",
            "has_invalid_weight",
            "has_missing_dimensions",
            "has_cast_error",
            "data_caveat",
        )
    )
    result_df = add_lineage(result_df, dataset_version, run_id, processed_at_iso)

    output_rows, cast_error_rows, orphan_fk_rows, flagged_rows = write_and_measure(
        result_df,
        output_uri,
        max_records_per_file=silver_cfg.max_records_per_file,
        orphan_cols=("has_untranslated_category",),
    )
    stats = SilverTableStats(
        table="products",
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
