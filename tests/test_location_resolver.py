"""Pure-Python unit tests for `src.common.location` and migration 003 parity."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

import src.common.db as db_module
from src.common.location import (
    BRAZIL_REGIONS,
    BRAZIL_STATES,
    CAPITAL_BY_KEY,
    DIACRITIC_FROM,
    DIACRITIC_TO,
    HIDDEN_MISSING_TOKENS,
    VALID_BRAZIL_STATES,
    CityRef,
    LocationResolver,
    MatchStatus,
    damerau_levenshtein,
    format_display_city,
    normalize_city_py,
    similarity_score,
)
from src.pipeline import silver as silver_pkg
from src.pipeline.silver import config as silver_config

MIGRATION_PATH = Path(__file__).resolve().parents[1] / "migrations" / "003_location_ref.sql"

SAMPLE_CITIES: tuple[CityRef, ...] = (
    CityRef("saopaulo", "SP", "São Paulo", 100, 20, True),
    CityRef("riodejaneiro", "RJ", "Rio de Janeiro", 80, 10, True),
    CityRef("belohorizonte", "MG", "Belo Horizonte", 50, 5, True),
    CityRef("curitiba", "PR", "Curitiba", 40, 5, True),
    CityRef("florianopolis", "SC", "Florianópolis", 20, 2, True),
    CityRef("campinas", "SP", "Campinas", 30, 4, False),
    CityRef("goias", "GO", "Goias", 3, 0, False),
    CityRef("santaluzia", "MG", "Santa Luzia", 9, 1, False),
    CityRef("santaluzia", "BA", "Santa Luzia", 2, 0, False),
    CityRef("parisi", "SP", "Parisi", 1, 0, False),
    CityRef("itapeva", "SP", "Itapeva", 5, 0, False),
    CityRef("itapema", "SC", "Itapema", 5, 0, False),
)


@pytest.fixture(scope="module")
def resolver() -> LocationResolver:
    return LocationResolver.from_cities(SAMPLE_CITIES)


# --- Reference data integrity -------------------------------------------------------------


def test_states_regions_and_silver_reexports_stay_in_sync() -> None:
    assert len(BRAZIL_STATES) == 27
    assert len(set(VALID_BRAZIL_STATES)) == 27
    assert VALID_BRAZIL_STATES == tuple(state.state_code for state in BRAZIL_STATES)
    assert VALID_BRAZIL_STATES == silver_config.VALID_BRAZIL_STATES
    assert VALID_BRAZIL_STATES == silver_pkg.VALID_BRAZIL_STATES
    assert DIACRITIC_FROM == silver_config.DIACRITIC_FROM == silver_pkg.DIACRITIC_FROM
    assert DIACRITIC_TO == silver_config.DIACRITIC_TO == silver_pkg.DIACRITIC_TO
    assert len(DIACRITIC_FROM) == len(DIACRITIC_TO) == 56
    assert HIDDEN_MISSING_TOKENS == silver_config.HIDDEN_MISSING_TOKENS
    assert HIDDEN_MISSING_TOKENS == silver_pkg.HIDDEN_MISSING_TOKENS

    assert len(BRAZIL_REGIONS) == 5
    region_codes = [code for region in BRAZIL_REGIONS for code in region.state_codes]
    assert len(region_codes) == 27
    assert set(region_codes) == set(VALID_BRAZIL_STATES)
    sizes = {region.region: len(region.state_codes) for region in BRAZIL_REGIONS}
    assert sizes == {"North": 7, "Northeast": 9, "Central-West": 4, "Southeast": 4, "South": 3}

    assert len(CAPITAL_BY_KEY) == 27
    assert ("palmas", "TO") in CAPITAL_BY_KEY
    assert ("palmas", "PR") not in CAPITAL_BY_KEY


def test_migration_003_matches_brazil_states() -> None:
    assert MIGRATION_PATH.is_file()
    sql_text = MIGRATION_PATH.read_text(encoding="utf-8")
    assert "CREATE EXTENSION IF NOT EXISTS pg_trgm" in sql_text
    assert "CREATE INDEX IF NOT EXISTS idx_city_ref_city_norm_trgm" in sql_text
    assert "CREATE INDEX IF NOT EXISTS idx_state_ref_name_norm_trgm" in sql_text
    assert "USING GIN (city_norm gin_trgm_ops)" in sql_text
    assert "USING GIN (state_name_norm gin_trgm_ops)" in sql_text
    assert "GRANT SELECT ON gold.state_ref, gold.city_ref TO agent_reader" in sql_text
    for state in BRAZIL_STATES:
        row = (
            f"('{state.state_code}', '{state.state_name}', '{state.state_name_norm}', "
            f"'{state.region}', '{state.region_pt}', '{state.capital_city}', "
            f"'{state.capital_city_norm}')"
        )
        assert row in sql_text, f"missing seed row for {state.state_code}"


# --- Normalization & display --------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("São Paulo", "saopaulo"),
        ("4º centenário", "4ocentenario"),
        ("florian&oacute;polis", "florianopolis"),
        ("sant%26apos%3bana", "santana"),
        ("sao paulo - sp", "saopaulo"),
        ("rio de janeiro / rio de janeiro", "riodejaneiro"),
        ("campinas, sp", "campinas"),
        ("vendas@creditparts.com.br", None),
        ("https://foo.com", None),
        ("04482255", None),
        ("sp / sp", None),
        ("SP", None),
        ("cidade", None),
        ("null", None),
        ("na", None),
        ("n/a", "n"),  # matches Silver Spark slash-stripping parity
        ("---", None),
        ("", None),
        ("   ", None),
        (None, None),
    ],
)
def test_normalize_city_py(raw: str | None, expected: str | None) -> None:
    assert normalize_city_py(raw) == expected


@pytest.mark.parametrize(
    ("raw_city", "city_norm", "state_code", "expected"),
    [
        ("saopaulo", "saopaulo", "SP", "São Paulo"),
        ("florianopolis", "florianopolis", "SC", "Florianópolis"),
        ("brasilia", "brasilia", "df", "Brasília"),
        ("sao jose dos campos", "saojosedoscampos", "SP", "Sao Jose dos Campos"),
        ("santa barbara d'oeste", "santabarbaradoeste", "SP", "Santa Barbara d'Oeste"),
        ("mogi-mirim / sp", "mogimirim", "SP", "Mogi-Mirim"),
        ("palmas", "palmas", "PR", "Palmas"),
    ],
)
def test_format_display_city(raw_city: str, city_norm: str, state_code: str, expected: str) -> None:
    assert format_display_city(raw_city, city_norm, state_code) == expected


def test_fuzzy_scoring_primitives() -> None:
    assert damerau_levenshtein("janiero", "janeiro") == 1
    assert damerau_levenshtein("", "abc") == 3
    assert similarity_score("curitiba", "curitiba") == 1.0
    assert similarity_score("", "curitiba") == 0.0
    assert similarity_score("paris", "parai") < 0.75


# --- Resolver: exact, aliases, regions, hints ---------------------------------------------


@pytest.mark.parametrize(
    ("query", "kwargs", "kind", "value", "state_code"),
    [
        ("SP", {}, "state", "SP", "SP"),
        ("rj", {}, "state", "RJ", "RJ"),
        ("Minas Gerais", {}, "state", "MG", "MG"),
        ("Espírito Santo", {}, "state", "ES", "ES"),
        ("Minas", {}, "state", "MG", "MG"),
        ("BH", {}, "city", "belohorizonte", "MG"),
        ("Floripa", {}, "city", "florianopolis", "SC"),
        ("Sampa", {}, "city", "saopaulo", "SP"),
        ("Rio", {"scope": "state"}, "state", "RJ", "RJ"),
        ("Rio", {"scope": "city"}, "city", "riodejaneiro", "RJ"),
        ("North", {}, "region", "North", None),
        ("miền Bắc", {}, "region", "North", None),
        ("miền Nam", {}, "region", "South", None),
        ("Sudeste", {}, "region", "Southeast", None),
        ("Centro-Oeste", {}, "region", "Central-West", None),
        ("khu vực Đông Nam", {}, "region", "Southeast", None),
        ("North region", {}, "region", "North", None),
        ("Campinas, SP", {}, "city", "campinas", "SP"),
        ("Campinas - SP", {}, "city", "campinas", "SP"),
        ("São Paulo, SP", {}, "city", "saopaulo", "SP"),
        ("bang São Paulo", {}, "state", "SP", "SP"),
        ("thành phố Rio de Janeiro", {}, "city", "riodejaneiro", "RJ"),
        ("São Paulo (state)", {}, "state", "SP", "SP"),
        ("São Paulo state", {}, "state", "SP", "SP"),
        ("São Paulo city", {}, "city", "saopaulo", "SP"),
        ("Santa Luzia, MG", {}, "city", "santaluzia", "MG"),
        ("Santa Luzia", {"state_hint": "Bahia"}, "city", "santaluzia", "BA"),
    ],
)
def test_resolve_exact(
    resolver: LocationResolver,
    query: str,
    kwargs: dict[str, Any],
    kind: str,
    value: str,
    state_code: str | None,
) -> None:
    res = resolver.resolve(query, **kwargs)
    assert res.status is MatchStatus.EXACT
    assert res.resolved is not None
    assert (res.resolved.kind, res.resolved.canonical_value, res.resolved.state_code) == (
        kind,
        value,
        state_code,
    )


@pytest.mark.parametrize("query", ["Rio", "São Paulo", "Rio de Janeiro", "Goiás"])
def test_resolve_city_vs_state_is_ambiguous(resolver: LocationResolver, query: str) -> None:
    res = resolver.resolve(query)
    assert res.status is MatchStatus.AMBIGUOUS
    assert res.reason == "city_vs_state"
    assert res.resolved is None
    assert {c.kind for c in res.candidates} == {"state", "city"}
    assert res.clarification_prompt


def test_resolve_multi_state_city_orders_by_volume(resolver: LocationResolver) -> None:
    res = resolver.resolve("Santa Luzia")
    assert res.status is MatchStatus.AMBIGUOUS
    assert res.reason == "multi_state_city"
    assert [c.state_code for c in res.candidates] == ["MG", "BA"]
    assert res.clarification_prompt


# --- Resolver: fuzzy ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("query", "kwargs", "kind", "value"),
    [
        ("Sao Paolo", {"scope": "city"}, "city", "saopaulo"),
        ("Rio de Janiero", {"scope": "city"}, "city", "riodejaneiro"),
        ("Curitba", {}, "city", "curitiba"),
        ("Belo Horisonte", {}, "city", "belohorizonte"),
        ("Minas Gerias", {}, "state", "MG"),
    ],
)
def test_resolve_fuzzy_auto_resolves_with_warning(
    resolver: LocationResolver,
    query: str,
    kwargs: dict[str, Any],
    kind: str,
    value: str,
) -> None:
    res = resolver.resolve(query, **kwargs)
    assert res.status is MatchStatus.FUZZY
    assert res.resolved is not None
    assert (res.resolved.kind, res.resolved.canonical_value) == (kind, value)
    assert 0.85 <= res.resolved.score < 1.0
    assert res.warning and "Fuzzy matched" in res.warning


def test_resolve_fuzzy_never_guesses_when_uncertain(resolver: LocationResolver) -> None:
    city_vs_state = resolver.resolve("Sao Paolo")
    assert city_vs_state.status is MatchStatus.AMBIGUOUS
    assert city_vs_state.reason == "city_vs_state"

    low_conf = resolver.resolve("Paris")
    assert low_conf.status is MatchStatus.AMBIGUOUS
    assert low_conf.reason == "low_confidence_fuzzy"
    assert low_conf.resolved is None
    assert [c.canonical_value for c in low_conf.candidates] == ["parisi"]

    tie = resolver.resolve("Itapeba")
    assert tie.status is MatchStatus.AMBIGUOUS
    assert tie.reason == "close_fuzzy_matches"
    assert {c.canonical_value for c in tie.candidates} == {"itapema", "itapeva"}


# --- Resolver: not found & validation -----------------------------------------------------


@pytest.mark.parametrize(
    ("query", "kwargs", "reason"),
    [
        ("Atlantis", {}, "no_match"),
        ("Tokyo", {}, "no_match"),
        ("New York", {}, "no_match"),
        ("", {}, "empty_query"),
        ("   ", {}, "empty_query"),
        (None, {}, "empty_query"),
        ("12345", {}, "invalid_query"),
        ("vendas@loja.com.br", {}, "invalid_query"),
        ("xx", {}, "too_short_for_fuzzy"),
        ("sp / sp", {}, "no_match"),
        ("Campinas", {"state_hint": "ZZ"}, "invalid_state_hint"),
        ("Campinas, SP", {"state_hint": "RJ"}, "conflicting_state_hint"),
    ],
)
def test_resolve_not_found(
    resolver: LocationResolver,
    query: str | None,
    kwargs: dict[str, Any],
    reason: str,
) -> None:
    res = resolver.resolve(query, **kwargs)
    assert res.status is MatchStatus.NOT_FOUND
    assert res.reason == reason
    assert res.resolved is None


def test_resolve_rejects_unknown_scope(resolver: LocationResolver) -> None:
    with pytest.raises(ValueError, match="Unsupported scope"):
        resolver.resolve("SP", scope="country")  # type: ignore[arg-type]


def test_from_postgres_loads_states_and_cities(monkeypatch: pytest.MonkeyPatch) -> None:
    state_rows = [
        (
            s.state_code,
            s.state_name,
            s.state_name_norm,
            s.region,
            s.region_pt,
            s.capital_city,
            s.capital_city_norm,
        )
        for s in BRAZIL_STATES
    ]
    city_rows = [("campinas", "SP", "Campinas", 30, 4, False)]
    executed: list[str] = []

    class _FakeCursor:
        def __init__(self) -> None:
            self._rows: list[tuple[Any, ...]] = []

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, sql_text: str) -> None:
            executed.append(sql_text)
            self._rows = state_rows if "gold.state_ref" in sql_text else city_rows

        def fetchall(self) -> list[tuple[Any, ...]]:
            return self._rows

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

    monkeypatch.setattr(db_module, "get_connection", lambda settings=None: _FakeConn())

    loaded = LocationResolver.from_postgres()
    assert len(executed) == 2
    assert "FROM gold.state_ref" in executed[0]
    assert "FROM gold.city_ref" in executed[1]

    state_res = loaded.resolve("SP")
    assert state_res.status is MatchStatus.EXACT
    assert state_res.resolved is not None
    assert state_res.resolved.canonical_value == "SP"

    city_res = loaded.resolve("Campinas, SP")
    assert city_res.status is MatchStatus.EXACT
    assert city_res.resolved is not None
    assert city_res.resolved.canonical_value == "campinas"
    assert city_res.resolved.customer_count == 30
    assert city_res.resolved.seller_count == 4
    assert loaded.resolve("Minas").resolved is not None
