"""Configuration, constants, and report models for the Silver layer."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from src.common.config import Settings

SILVER_TABLES: tuple[str, ...] = (
    "dim_geolocation",
    "customers",
    "sellers",
    "products",
    "order_items",
    "order_payments",
    "order_reviews",
    "orders",
)

SILVER_MANIFEST_NAME = "_silver_manifest"
QUARANTINE_PREFIX = "_quarantine"

# Brazil bounding box widened eastward to -32.0 to keep Fernando de Noronha (~ -32.4).
BRAZIL_LAT_MIN = -34.0
BRAZIL_LAT_MAX = 6.0
BRAZIL_LNG_MIN = -74.0
BRAZIL_LNG_MAX = -32.0

# Half-open stable analysis window [start, end): 2017-01-01 .. 2018-08-31 23:59:59.
DEFAULT_STABLE_WINDOW_START = "2017-01-01 00:00:00"
DEFAULT_STABLE_WINDOW_END = "2018-09-01 00:00:00"

DEFAULT_MAX_SHIPPING_LIMIT_DAYS = 365
DEFAULT_MAX_RECORDS_PER_FILE = 250_000
DEFAULT_MAX_ZIP_COORD_SPREAD_KM = 50.0
TITLE_FORM_LAUNCH_DATE = "2018-04-26"
PAYMENT_MISMATCH_TOLERANCE_BRL = 1.0
SANITY_MIN_YEAR = 2010
SANITY_MAX_YEAR = 2050

VALID_BRAZIL_STATES: tuple[str, ...] = (
    "AC",
    "AL",
    "AP",
    "AM",
    "BA",
    "CE",
    "DF",
    "ES",
    "GO",
    "MA",
    "MT",
    "MS",
    "MG",
    "PA",
    "PB",
    "PR",
    "PE",
    "PI",
    "RJ",
    "RN",
    "RS",
    "RO",
    "RR",
    "SC",
    "SP",
    "SE",
    "TO",
)

VALID_ORDER_STATUSES: tuple[str, ...] = (
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "unavailable",
    "canceled",
)

EXTRA_CATEGORY_TRANSLATIONS: tuple[tuple[str, str], ...] = (
    ("pc_gamer", "pc_gamer"),
    (
        "portateis_cozinha_e_preparadores_de_alimentos",
        "portable_kitchen_and_food_preparers",
    ),
)

CATEGORY_EN_TYPO_FIXES: dict[str, str] = {
    "home_confort": "home_comfort",
    "home_confort_2": "home_comfort_2",
    "fashio_female_clothing": "fashion_female_clothing",
    "costruction_tools_garden": "construction_tools_garden",
    "costruction_tools_tools": "construction_tools_tools",
    "arts_and_craftmanship": "arts_and_craftsmanship",
}

# Exact 56-to-56 character mapping for Portuguese diacritics + ordinal indicators (º/ª).
DIACRITIC_FROM = "áàâãäåéèêëíìîïóòôõöúùûüçñýÿÁÀÂÃÄÅÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑÝŸºª"
DIACRITIC_TO = "aaaaaaeeeeiiiiooooouuuucnyyAAAAAAEEEEIIIIOOOOOUUUUCNYYoa"

HIDDEN_MISSING_TOKENS: tuple[str, ...] = (
    "null",
    "none",
    "na",
    "n/a",
    "nan",
    "-",
    "--",
    "...",
)

VALID_CORRUPT_MODES = frozenset({"quarantine", "fail"})


@dataclass(frozen=True)
class SilverConfig:
    """Configurable business thresholds and operational limits for Silver transforms."""

    on_corrupt: str = "quarantine"
    stable_window_start: str = DEFAULT_STABLE_WINDOW_START
    stable_window_end: str = DEFAULT_STABLE_WINDOW_END
    max_shipping_limit_days: int = DEFAULT_MAX_SHIPPING_LIMIT_DAYS
    max_zip_coord_spread_km: float = DEFAULT_MAX_ZIP_COORD_SPREAD_KM
    title_form_launch_date: str = TITLE_FORM_LAUNCH_DATE
    payment_mismatch_tolerance_brl: float = PAYMENT_MISMATCH_TOLERANCE_BRL
    brazil_lat_min: float = BRAZIL_LAT_MIN
    brazil_lat_max: float = BRAZIL_LAT_MAX
    brazil_lng_min: float = BRAZIL_LNG_MIN
    brazil_lng_max: float = BRAZIL_LNG_MAX
    sanity_min_year: int = SANITY_MIN_YEAR
    sanity_max_year: int = SANITY_MAX_YEAR
    max_records_per_file: int = DEFAULT_MAX_RECORDS_PER_FILE
    valid_order_statuses: tuple[str, ...] = VALID_ORDER_STATUSES
    extra_category_translations: tuple[tuple[str, str], ...] = EXTRA_CATEGORY_TRANSLATIONS
    category_en_typo_fixes: dict[str, str] = field(
        default_factory=lambda: dict(CATEGORY_EN_TYPO_FIXES)
    )

    def __post_init__(self) -> None:
        if self.on_corrupt not in VALID_CORRUPT_MODES:
            raise ValueError(
                f"Unsupported on_corrupt mode '{self.on_corrupt}'. Expected one of "
                f"{sorted(VALID_CORRUPT_MODES)}."
            )
        if self.max_records_per_file < 1:
            raise ValueError(f"max_records_per_file must be >= 1, got {self.max_records_per_file}")
        if self.max_zip_coord_spread_km <= 0:
            raise ValueError(
                f"max_zip_coord_spread_km must be > 0, got {self.max_zip_coord_spread_km}"
            )


@dataclass(frozen=True)
class SilverTableStats:
    """Row-level metrics and timing captured for one Silver table."""

    table: str
    input_rows: int
    corrupt_rows: int
    null_pk_quarantined: int
    duplicate_pk_dropped: int
    output_rows: int
    cast_error_rows: int
    orphan_fk_rows: int
    flagged_rows: int
    elapsed_s: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "table": self.table,
            "input_rows": self.input_rows,
            "corrupt_rows": self.corrupt_rows,
            "null_pk_quarantined": self.null_pk_quarantined,
            "duplicate_pk_dropped": self.duplicate_pk_dropped,
            "output_rows": self.output_rows,
            "cast_error_rows": self.cast_error_rows,
            "orphan_fk_rows": self.orphan_fk_rows,
            "flagged_rows": self.flagged_rows,
            "elapsed_s": round(self.elapsed_s, 3),
        }


@dataclass(frozen=True)
class SilverRunReport:
    """Summary report for a complete Silver pipeline run."""

    run_id: str
    dataset_version: str
    bronze_base_uri: str
    silver_base_uri: str
    tables: dict[str, SilverTableStats]
    total_elapsed_s: float

    @property
    def row_counts(self) -> dict[str, int]:
        return {name: stats.output_rows for name, stats in self.tables.items()}

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dataset_version": self.dataset_version,
            "bronze_base_uri": self.bronze_base_uri,
            "silver_base_uri": self.silver_base_uri,
            "total_elapsed_s": round(self.total_elapsed_s, 3),
            "tables": {name: stats.to_dict() for name, stats in self.tables.items()},
        }


def resolve_layer_uri(
    layer: str,
    table: str,
    dataset_version: str,
    settings: Settings,
    base_uri: str | None = None,
) -> str:
    """Resolve the Parquet URI for a table, honoring an optional base URI override."""
    if base_uri:
        return f"{base_uri.rstrip('/')}/{table}"
    return settings.lake_uri(layer, table, dataset_version=dataset_version)


@dataclass(frozen=True)
class SilverRunContext:
    """Resolved URIs, run identifiers, and configuration shared across Silver builders."""

    dataset_version: str
    run_id: str
    processed_at_iso: str
    silver_cfg: SilverConfig
    settings: Settings
    bronze_base_uri: str | None = None
    silver_base_uri: str | None = None

    @property
    def resolved_bronze_base(self) -> str:
        if self.bronze_base_uri:
            return self.bronze_base_uri.rstrip("/")
        return f"s3a://{self.settings.minio_bucket}/bronze/{self.dataset_version}"

    @property
    def resolved_silver_base(self) -> str:
        if self.silver_base_uri:
            return self.silver_base_uri.rstrip("/")
        return f"s3a://{self.settings.minio_bucket}/silver/{self.dataset_version}"

    def bronze_uri(self, table: str) -> str:
        return resolve_layer_uri(
            "bronze", table, self.dataset_version, self.settings, base_uri=self.bronze_base_uri
        )

    def silver_uri(self, table: str) -> str:
        return resolve_layer_uri(
            "silver", table, self.dataset_version, self.settings, base_uri=self.silver_base_uri
        )

    def quarantine_uri(self, table: str) -> str:
        return f"{self.resolved_silver_base}/{QUARANTINE_PREFIX}/{table}"

    def null_pk_quarantine_uri(self, table: str) -> str:
        return f"{self.resolved_silver_base}/{QUARANTINE_PREFIX}/{table}_null_pk"


def canonicalize_category_en(raw_en: str | None) -> str | None:
    """Normalize an English category name and fix known dataset typos."""
    if raw_en is None:
        return None
    cleaned = raw_en.strip().lower()
    if not cleaned:
        return None
    return CATEGORY_EN_TYPO_FIXES.get(cleaned, cleaned)
