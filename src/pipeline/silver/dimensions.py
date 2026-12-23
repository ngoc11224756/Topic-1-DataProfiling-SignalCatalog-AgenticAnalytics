"""Silver dimension table transforms: dim_geolocation, customers, sellers, products."""

from __future__ import annotations

import time
from itertools import chain
from typing import TYPE_CHECKING

from src.pipeline.silver.config import SilverRunContext, SilverTableStats
from src.pipeline.silver.helpers import (
    clean_nullable_string,
    concat_caveats,
    dedup_by_pk,
    finalize_silver_table,
    normalize_city,
    normalize_zip,
    quarantine_null_pk,
    read_bronze_clean,
    try_cast_columns,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def build_dim_geolocation(spark: SparkSession, ctx: SilverRunContext) -> SilverTableStats:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    cfg = ctx.silver_cfg
    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "geolocation",
        ctx.bronze_uri("geolocation"),
        ctx.quarantine_uri("geolocation"),
        cfg.on_corrupt,
    )

    zip_clean, has_invalid_zip = normalize_zip("geolocation_zip_code_prefix")
    city_norm, _ = normalize_city("geolocation_city", strip_state_suffix=True)
    casted, has_cast_error = try_cast_columns(
        [
            ("geolocation_lat", "lat", "double"),
            ("geolocation_lng", "lng", "double"),
        ]
    )
    lat_raw, lng_raw = casted["lat"], casted["lng"]
    in_brazil = F.coalesce(
        lat_raw.between(cfg.brazil_lat_min, cfg.brazil_lat_max)
        & lng_raw.between(cfg.brazil_lng_min, cfg.brazil_lng_max),
        F.lit(False),
    )
    outside_brazil = F.coalesce(
        lat_raw.isNotNull() & lng_raw.isNotNull() & ~in_brazil,
        F.lit(False),
    )

    # Null out-of-Brazil coordinates FIRST (keeping Fernando de Noronha), THEN deduplicate,
    # and finally aggregate median lat/lng + representative city & spaceless city_norm per ZIP.
    normalized_df = raw_df.select(
        zip_clean.alias("zip_code_prefix"),
        has_invalid_zip.alias("has_invalid_zip"),
        lat_raw.alias("lat_raw"),
        lng_raw.alias("lng_raw"),
        F.when(in_brazil, lat_raw).alias("valid_lat"),
        F.when(in_brazil, lng_raw).alias("valid_lng"),
        in_brazil.alias("in_brazil"),
        outside_brazil.alias("outside_brazil"),
        clean_nullable_string("geolocation_city").alias("city_raw"),
        city_norm.alias("city_norm"),
        F.upper(clean_nullable_string("geolocation_state")).alias("state_norm"),
        has_cast_error.alias("has_cast_error"),
    )

    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        normalized_df,
        "dim_geolocation",
        ["zip_code_prefix"],
        ctx.null_pk_quarantine_uri("dim_geolocation"),
        cfg.on_corrupt,
    )

    typed_df = valid_pk_df.dropDuplicates(
        [
            "zip_code_prefix",
            "valid_lat",
            "valid_lng",
            "city_raw",
            "city_norm",
            "state_norm",
            "outside_brazil",
            "has_cast_error",
        ]
    )

    w_norm_cnt = Window.partitionBy("zip_code_prefix", "city_norm", "state_norm")
    w_mode = Window.partitionBy("zip_code_prefix").orderBy(
        F.col("city_norm").isNull().asc(),
        F.col("_norm_cnt").desc(),
        F.col("_raw_cnt").desc(),
        F.col("city_norm").asc_nulls_last(),
        F.col("city_raw").asc_nulls_last(),
        F.col("state_norm").asc_nulls_last(),
    )
    mode_df = (
        typed_df.groupBy("zip_code_prefix", "city_norm", "state_norm", "city_raw")
        .agg(F.count("*").alias("_raw_cnt"))
        .withColumn("_norm_cnt", F.sum("_raw_cnt").over(w_norm_cnt))
        .withColumn("_rn", F.row_number().over(w_mode))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("zip_code_prefix").alias("_mode_zip"),
            F.when(F.col("city_norm").isNotNull(), F.col("city_raw")).alias("city"),
            F.col("city_norm").alias("city_norm"),
            F.col("state_norm").alias("state"),
        )
    )

    agg_df = typed_df.groupBy("zip_code_prefix").agg(
        F.percentile_approx(F.col("valid_lat"), 0.5).alias("lat"),
        F.percentile_approx(F.col("valid_lng"), 0.5).alias("lng"),
        F.round(
            F.lit(111.0)
            * F.greatest(
                F.max("valid_lat") - F.min("valid_lat"),
                F.max("valid_lng") - F.min("valid_lng"),
            ),
            2,
        ).alias("coord_spread_km"),
        F.coalesce(F.countDistinct("state_norm") > 1, F.lit(False)).alias("has_multi_state_zip"),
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
            "has_wide_coord_spread",
            F.coalesce(
                F.col("coord_spread_km") > F.lit(cfg.max_zip_coord_spread_km),
                F.lit(False),
            ),
        )
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(~F.col("has_valid_coords"), F.lit("no_valid_brazil_coords")),
                F.when(
                    F.col("has_valid_coords") & (F.col("outside_brazil_coord_count") > 0),
                    F.lit("partial_outside_brazil_coords"),
                ),
                F.when(F.col("has_wide_coord_spread"), F.lit("wide_coord_spread")),
                F.when(F.col("has_multi_state_zip"), F.lit("multi_state_zip")),
                F.when(F.col("has_invalid_zip"), F.lit("invalid_zip")),
                F.when(F.col("has_cast_error"), F.lit("cast_error")),
            ),
        )
        .select(
            "zip_code_prefix",
            "lat",
            "lng",
            "city",
            "city_norm",
            "state",
            "coord_spread_km",
            "has_wide_coord_spread",
            "has_multi_state_zip",
            "raw_coord_count",
            "valid_coord_count",
            "outside_brazil_coord_count",
            "has_valid_coords",
            "has_invalid_zip",
            "has_cast_error",
            "data_caveat",
        )
    )
    return finalize_silver_table(
        result_df,
        ctx=ctx,
        table="dim_geolocation",
        started_at=t0,
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        track_dup_drop=False,
    )


def _build_party_dimension(
    spark: SparkSession,
    ctx: SilverRunContext,
    *,
    table_name: str,
    prefix: str,
    geo_zip_lookup: DataFrame,
    include_unique_id: bool = False,
) -> SilverTableStats:
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    raw_df, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        table_name,
        ctx.bronze_uri(table_name),
        ctx.quarantine_uri(table_name),
        ctx.silver_cfg.on_corrupt,
    )

    id_col = f"{prefix}_id"
    zip_col = f"{prefix}_zip_code_prefix"
    city_col = f"{prefix}_city"
    state_col = f"{prefix}_state"
    zip_clean, has_invalid_zip = normalize_zip(zip_col)
    city_norm, has_invalid_city = normalize_city(city_col, strip_state_suffix=True)

    select_exprs = [clean_nullable_string(id_col).alias(id_col)]
    if include_unique_id:
        select_exprs.append(clean_nullable_string("customer_unique_id").alias("customer_unique_id"))
    select_exprs.extend(
        [
            zip_clean.alias(zip_col),
            clean_nullable_string(city_col).alias(city_col),
            city_norm.alias(f"{prefix}_city_norm"),
            F.upper(clean_nullable_string(state_col)).alias(state_col),
            has_invalid_zip.alias("has_invalid_zip"),
            has_invalid_city.alias("has_invalid_city"),
        ]
    )
    if "_ingested_at" in raw_df.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_df.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        table_name,
        [id_col],
        ctx.null_pk_quarantine_uri(table_name),
        ctx.silver_cfg.on_corrupt,
    )
    dedup_order = [F.col(zip_col).asc_nulls_last()]
    if include_unique_id:
        dedup_order.insert(0, F.col("customer_unique_id").asc_nulls_last())
    dedup_df = dedup_by_pk(valid_pk_df, [id_col], dedup_order)

    result_df = (
        dedup_df.join(
            F.broadcast(geo_zip_lookup),
            dedup_df[zip_col] == geo_zip_lookup["_geo_zip"],
            "left",
        )
        .withColumn("has_geolocation_match", F.col("_geo_zip").isNotNull())
        .withColumn("has_orphan_zip", ~F.col("has_geolocation_match"))
        .withColumn(
            "has_state_zip_mismatch",
            F.coalesce(
                F.col("_geo_state").isNotNull()
                & F.col(state_col).isNotNull()
                & (F.col(state_col) != F.col("_geo_state")),
                F.lit(False),
            ),
        )
        .drop("_geo_zip", "_geo_state")
        .withColumn("has_cast_error", F.lit(False))
        .withColumn(
            "data_caveat",
            concat_caveats(
                F.when(F.col("has_orphan_zip"), F.lit("orphan_zip_code")),
                F.when(F.col("has_state_zip_mismatch"), F.lit("state_zip_mismatch")),
                F.when(F.col("has_invalid_zip"), F.lit("invalid_zip")),
                F.when(F.col("has_invalid_city"), F.lit("invalid_city")),
            ),
        )
    )
    return finalize_silver_table(
        result_df,
        ctx=ctx,
        table=table_name,
        started_at=t0,
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        orphan_cols=("has_orphan_zip",),
    )


def build_customers(
    spark: SparkSession,
    ctx: SilverRunContext,
    geo_zip_lookup: DataFrame,
) -> SilverTableStats:
    return _build_party_dimension(
        spark,
        ctx,
        table_name="customers",
        prefix="customer",
        geo_zip_lookup=geo_zip_lookup,
        include_unique_id=True,
    )


def build_sellers(
    spark: SparkSession,
    ctx: SilverRunContext,
    geo_zip_lookup: DataFrame,
) -> SilverTableStats:
    return _build_party_dimension(
        spark,
        ctx,
        table_name="sellers",
        prefix="seller",
        geo_zip_lookup=geo_zip_lookup,
    )


def build_products(spark: SparkSession, ctx: SilverRunContext) -> SilverTableStats:
    from pyspark.sql import functions as F

    t0 = time.monotonic()
    cfg = ctx.silver_cfg
    raw_products, input_rows, corrupt_rows = read_bronze_clean(
        spark,
        "products",
        ctx.bronze_uri("products"),
        ctx.quarantine_uri("products"),
        cfg.on_corrupt,
    )
    raw_tr, _, _ = read_bronze_clean(
        spark,
        "product_category_name_translation",
        ctx.bronze_uri("product_category_name_translation"),
        ctx.quarantine_uri("product_category_name_translation"),
        cfg.on_corrupt,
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
        list(cfg.extra_category_translations),
        ["tr_cat_pt", "tr_cat_en"],
    )
    missing_extras = extra_tr_df.join(tr_clean.select("tr_cat_pt"), "tr_cat_pt", "left_anti")

    typo_map_expr = F.create_map(
        *[F.lit(item) for item in chain.from_iterable(cfg.category_en_typo_fixes.items())]
    )
    full_tr = tr_clean.unionByName(missing_extras).select(
        F.col("tr_cat_pt"),
        F.coalesce(typo_map_expr[F.col("tr_cat_en")], F.col("tr_cat_en")).alias("tr_cat_en"),
    )

    cat_pt_clean = F.lower(clean_nullable_string("product_category_name"))
    casted, has_cast_error = try_cast_columns(
        [
            ("product_name_lenght", "name_len", "int"),
            ("product_description_lenght", "desc_len", "int"),
            ("product_photos_qty", "photos_qty", "int"),
            ("product_weight_g", "weight_raw", "int"),
            ("product_length_cm", "length_raw", "int"),
            ("product_height_cm", "height_raw", "int"),
            ("product_width_cm", "width_raw", "int"),
        ]
    )

    select_exprs = [
        clean_nullable_string("product_id").alias("product_id"),
        cat_pt_clean.alias("_cat_pt_clean"),
        casted["name_len"].alias("product_name_length"),
        casted["desc_len"].alias("product_description_length"),
        casted["photos_qty"].alias("product_photos_qty"),
        casted["weight_raw"].alias("_weight_raw"),
        casted["length_raw"].alias("_length_raw"),
        casted["height_raw"].alias("_height_raw"),
        casted["width_raw"].alias("_width_raw"),
        has_cast_error.alias("has_cast_error"),
    ]
    if "_ingested_at" in raw_products.columns:
        select_exprs.append(F.col("_ingested_at"))

    typed_df = raw_products.select(*select_exprs)
    valid_pk_df, null_pk_quarantined = quarantine_null_pk(
        typed_df,
        "products",
        ["product_id"],
        ctx.null_pk_quarantine_uri("products"),
        cfg.on_corrupt,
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
        .withColumn("is_category_missing", F.col("_cat_pt_clean").isNull())
        .withColumn(
            "has_untranslated_category",
            F.col("_cat_pt_clean").isNotNull() & F.col("tr_cat_en").isNull(),
        )
        .withColumn("product_category_name_pt", F.col("_cat_pt_clean"))
        .withColumn(
            "product_category_name_en",
            F.coalesce(F.col("tr_cat_en"), F.col("_cat_pt_clean")),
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
                F.when(F.col("is_category_missing"), F.lit("category_missing")),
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
            "is_category_missing",
            "has_untranslated_category",
            "has_invalid_weight",
            "has_missing_dimensions",
            "has_cast_error",
            "data_caveat",
        )
    )
    return finalize_silver_table(
        result_df,
        ctx=ctx,
        table="products",
        started_at=t0,
        input_rows=input_rows,
        corrupt_rows=corrupt_rows,
        null_pk_quarantined=null_pk_quarantined,
        orphan_cols=("has_untranslated_category",),
    )
