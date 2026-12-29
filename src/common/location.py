"""Brazilian location reference data, pure-Python city normalization, and query-time resolver.

Zero external dependencies so M4 agents and unit tests can import it without PySpark or a live
database. Silver (`src.pipeline.silver.config`) re-exports the shared state, diacritic, and
hidden-missing constants from this module so ETL and query-time matching never drift.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from difflib import SequenceMatcher
from enum import Enum
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from src.common.config import Settings

# Exact 56-to-56 character mapping for Portuguese diacritics + ordinal indicators (º/ª).
DIACRITIC_FROM = "áàâãäåéèêëíìîïóòôõöúùûüçñýÿÁÀÂÃÄÅÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑÝŸºª"
DIACRITIC_TO = "aaaaaaeeeeiiiiooooouuuucnyyAAAAAAEEEEIIIIOOOOOUUUUCNYYoa"
_DIACRITIC_TABLE = str.maketrans(DIACRITIC_FROM, DIACRITIC_TO)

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
_HIDDEN_MISSING_SET = frozenset(HIDDEN_MISSING_TOKENS)


@dataclass(frozen=True)
class StateRef:
    """Canonical metadata for one of Brazil's 27 federative units."""

    state_code: str
    state_name: str
    state_name_norm: str
    region: str
    region_pt: str
    capital_city: str
    capital_city_norm: str


@dataclass(frozen=True)
class RegionRef:
    """Canonical metadata for one of Brazil's 5 IBGE macro-regions."""

    region: str
    region_pt: str
    state_codes: tuple[str, ...]


@dataclass(frozen=True)
class CityRef:
    """Reference city entry derived from Silver `customers` and `sellers`."""

    city_norm: str
    state_code: str
    display_city: str
    customer_count: int = 0
    seller_count: int = 0
    is_capital: bool = False


class MatchStatus(str, Enum):
    """Outcome classification for query-time location resolution."""

    EXACT = "exact"
    FUZZY = "fuzzy"
    AMBIGUOUS = "ambiguous"
    NOT_FOUND = "not_found"


@dataclass(frozen=True)
class LocationCandidate:
    """Single resolved or suggested state, city, or region candidate."""

    kind: Literal["state", "city", "region"]
    canonical_value: str
    display_name: str
    state_code: str | None = None
    state_codes: tuple[str, ...] = ()
    score: float = 1.0
    match_source: str = "exact"
    customer_count: int | None = None
    seller_count: int | None = None


@dataclass(frozen=True)
class LocationResolution:
    """Structured result returned by `LocationResolver.resolve()`."""

    query: str
    status: MatchStatus
    resolved: LocationCandidate | None = None
    candidates: tuple[LocationCandidate, ...] = ()
    reason: str | None = None
    warning: str | None = None
    clarification_prompt: str | None = None


# All 27 Brazilian federative units in the canonical VALID_BRAZIL_STATES order.
BRAZIL_STATES: tuple[StateRef, ...] = (
    StateRef("AC", "Acre", "acre", "North", "Norte", "Rio Branco", "riobranco"),
    StateRef("AL", "Alagoas", "alagoas", "Northeast", "Nordeste", "Maceió", "maceio"),
    StateRef("AP", "Amapá", "amapa", "North", "Norte", "Macapá", "macapa"),
    StateRef("AM", "Amazonas", "amazonas", "North", "Norte", "Manaus", "manaus"),
    StateRef("BA", "Bahia", "bahia", "Northeast", "Nordeste", "Salvador", "salvador"),
    StateRef("CE", "Ceará", "ceara", "Northeast", "Nordeste", "Fortaleza", "fortaleza"),
    StateRef(
        "DF",
        "Distrito Federal",
        "distritofederal",
        "Central-West",
        "Centro-Oeste",
        "Brasília",
        "brasilia",
    ),
    StateRef(
        "ES",
        "Espírito Santo",
        "espiritosanto",
        "Southeast",
        "Sudeste",
        "Vitória",
        "vitoria",
    ),
    StateRef("GO", "Goiás", "goias", "Central-West", "Centro-Oeste", "Goiânia", "goiania"),
    StateRef("MA", "Maranhão", "maranhao", "Northeast", "Nordeste", "São Luís", "saoluis"),
    StateRef(
        "MT",
        "Mato Grosso",
        "matogrosso",
        "Central-West",
        "Centro-Oeste",
        "Cuiabá",
        "cuiaba",
    ),
    StateRef(
        "MS",
        "Mato Grosso do Sul",
        "matogrossodosul",
        "Central-West",
        "Centro-Oeste",
        "Campo Grande",
        "campogrande",
    ),
    StateRef(
        "MG",
        "Minas Gerais",
        "minasgerais",
        "Southeast",
        "Sudeste",
        "Belo Horizonte",
        "belohorizonte",
    ),
    StateRef("PA", "Pará", "para", "North", "Norte", "Belém", "belem"),
    StateRef("PB", "Paraíba", "paraiba", "Northeast", "Nordeste", "João Pessoa", "joaopessoa"),
    StateRef("PR", "Paraná", "parana", "South", "Sul", "Curitiba", "curitiba"),
    StateRef("PE", "Pernambuco", "pernambuco", "Northeast", "Nordeste", "Recife", "recife"),
    StateRef("PI", "Piauí", "piaui", "Northeast", "Nordeste", "Teresina", "teresina"),
    StateRef(
        "RJ",
        "Rio de Janeiro",
        "riodejaneiro",
        "Southeast",
        "Sudeste",
        "Rio de Janeiro",
        "riodejaneiro",
    ),
    StateRef(
        "RN",
        "Rio Grande do Norte",
        "riograndedonorte",
        "Northeast",
        "Nordeste",
        "Natal",
        "natal",
    ),
    StateRef(
        "RS",
        "Rio Grande do Sul",
        "riograndedosul",
        "South",
        "Sul",
        "Porto Alegre",
        "portoalegre",
    ),
    StateRef("RO", "Rondônia", "rondonia", "North", "Norte", "Porto Velho", "portovelho"),
    StateRef("RR", "Roraima", "roraima", "North", "Norte", "Boa Vista", "boavista"),
    StateRef(
        "SC",
        "Santa Catarina",
        "santacatarina",
        "South",
        "Sul",
        "Florianópolis",
        "florianopolis",
    ),
    StateRef("SP", "São Paulo", "saopaulo", "Southeast", "Sudeste", "São Paulo", "saopaulo"),
    StateRef("SE", "Sergipe", "sergipe", "Northeast", "Nordeste", "Aracaju", "aracaju"),
    StateRef("TO", "Tocantins", "tocantins", "North", "Norte", "Palmas", "palmas"),
)

VALID_BRAZIL_STATES: tuple[str, ...] = tuple(s.state_code for s in BRAZIL_STATES)
_VALID_STATES_LOWER = frozenset(code.lower() for code in VALID_BRAZIL_STATES)
_UF_UNION_REGEX = "|".join(code.lower() for code in VALID_BRAZIL_STATES)

STATE_BY_CODE: dict[str, StateRef] = {s.state_code: s for s in BRAZIL_STATES}
STATE_BY_NAME_NORM: dict[str, StateRef] = {s.state_name_norm: s for s in BRAZIL_STATES}
# Keyed by (city_norm, state_code) so non-capital homonyms (e.g., Palmas/PR) are never flagged.
CAPITAL_BY_KEY: dict[tuple[str, str], StateRef] = {
    (s.capital_city_norm, s.state_code): s for s in BRAZIL_STATES
}

BRAZIL_REGIONS: tuple[RegionRef, ...] = (
    RegionRef(
        "North",
        "Norte",
        tuple(sorted(s.state_code for s in BRAZIL_STATES if s.region == "North")),
    ),
    RegionRef(
        "Northeast",
        "Nordeste",
        tuple(sorted(s.state_code for s in BRAZIL_STATES if s.region == "Northeast")),
    ),
    RegionRef(
        "Central-West",
        "Centro-Oeste",
        tuple(sorted(s.state_code for s in BRAZIL_STATES if s.region == "Central-West")),
    ),
    RegionRef(
        "Southeast",
        "Sudeste",
        tuple(sorted(s.state_code for s in BRAZIL_STATES if s.region == "Southeast")),
    ),
    RegionRef(
        "South",
        "Sul",
        tuple(sorted(s.state_code for s in BRAZIL_STATES if s.region == "South")),
    ),
)
_REGION_BY_NAME: dict[str, RegionRef] = {r.region: r for r in BRAZIL_REGIONS}

REGION_BY_ALIAS: dict[str, RegionRef] = {
    "north": _REGION_BY_NAME["North"],
    "norte": _REGION_BY_NAME["North"],
    "bac": _REGION_BY_NAME["North"],
    "mienbac": _REGION_BY_NAME["North"],
    "northeast": _REGION_BY_NAME["Northeast"],
    "nordeste": _REGION_BY_NAME["Northeast"],
    "dongbac": _REGION_BY_NAME["Northeast"],
    "miendongbac": _REGION_BY_NAME["Northeast"],
    "centralwest": _REGION_BY_NAME["Central-West"],
    "centerwest": _REGION_BY_NAME["Central-West"],
    "midwest": _REGION_BY_NAME["Central-West"],
    "centrooeste": _REGION_BY_NAME["Central-West"],
    "trungtay": _REGION_BY_NAME["Central-West"],
    "mientrungtay": _REGION_BY_NAME["Central-West"],
    "southeast": _REGION_BY_NAME["Southeast"],
    "sudeste": _REGION_BY_NAME["Southeast"],
    "dongnam": _REGION_BY_NAME["Southeast"],
    "miendongnam": _REGION_BY_NAME["Southeast"],
    "south": _REGION_BY_NAME["South"],
    "sul": _REGION_BY_NAME["South"],
    "nam": _REGION_BY_NAME["South"],
    "miennam": _REGION_BY_NAME["South"],
}

# "rio" intentionally appears in both maps so scope="auto" flags city_vs_state ambiguity.
STATE_ALIASES: dict[str, str] = {
    "minas": "MG",
    "rio": "RJ",
}

CITY_ALIASES: dict[str, tuple[str, str]] = {
    "bh": ("belohorizonte", "MG"),
    "beaga": ("belohorizonte", "MG"),
    "floripa": ("florianopolis", "SC"),
    "sampa": ("saopaulo", "SP"),
    "poa": ("portoalegre", "RS"),
    "bsb": ("brasilia", "DF"),
    "rio": ("riodejaneiro", "RJ"),
}

_CONTACT_GARBAGE_RE = re.compile(r"@|https?://|\.com(\.|$)")
_CONTROL_WS_RE = re.compile(r"[\r\n\t]+")
_MULTI_WS_RE = re.compile(r"\s+")
_STATE_PREFIX_DELIM_RE = re.compile(r"\s*[/\\,].*$")
_STATE_HYPHEN_SUFFIX_RE = re.compile(rf"\s*-\s*({_UF_UNION_REGEX})$")
_CITY_SEP_RE = re.compile(r"['`´\-\.\*\(\)]")
_NON_ALNUM_SPACE_RE = re.compile(r"[^a-z0-9 ]")
_DIGITS_ONLY_RE = re.compile(r"^[0-9]+$")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]")
_HTML_ENTITY_RE = re.compile(r"&oacute;|%26apos%3b|&apos;", re.IGNORECASE)
_INLINE_UF_DELIM_RE = re.compile(r"^(.+?)\s*[,/\-]\s*([a-z]{2})$")
_INLINE_UF_PAREN_RE = re.compile(r"^(.+?)\s*\(\s*([a-z]{2})\s*\)$")

_PT_LOWER_PARTICLES = frozenset({"da", "das", "de", "do", "dos", "e"})

_VALID_SCOPES = frozenset({"auto", "state", "city", "region"})

_SCOPE_PREFIXES: tuple[tuple[str, Literal["state", "city", "region"]], ...] = (
    ("estado de", "state"),
    ("estado do", "state"),
    ("estado da", "state"),
    ("state of", "state"),
    ("estado", "state"),
    ("state", "state"),
    ("bang", "state"),
    ("tinh", "state"),
    ("uf", "state"),
    ("municipio de", "city"),
    ("cidade de", "city"),
    ("cidade do", "city"),
    ("cidade da", "city"),
    ("thanh pho", "city"),
    ("municipio", "city"),
    ("city of", "city"),
    ("cidade", "city"),
    ("city", "city"),
    ("tp.", "city"),
    ("tp", "city"),
    ("region of", "region"),
    ("khu vuc", "region"),
    ("region", "region"),
    ("regiao", "region"),
    ("mien", "region"),
    ("vung", "region"),
)

_SCOPE_SUFFIX_PATTERNS: tuple[tuple[re.Pattern[str], Literal["state", "city", "region"]], ...] = (
    (re.compile(r"^(.+?)\s*\(\s*(?:state|estado|bang|tinh|uf)\s*\)$"), "state"),
    (re.compile(r"^(.+?)\s*\(\s*(?:city|cidade|municipio|thanh pho|tp\.?)\s*\)$"), "city"),
    (re.compile(r"^(.+?)\s*\(\s*(?:region|regiao|khu vuc|mien|vung)\s*\)$"), "region"),
    (re.compile(r"^(.+?)\s+(?:state|uf)$"), "state"),
    (re.compile(r"^(.+?)\s+city$"), "city"),
    (re.compile(r"^(.+?)\s+region$"), "region"),
)

_TIE_EPS = 1e-9


def _decode_html_entities(text: str, *, accented: bool) -> str:
    """Decode the known HTML/URL entities seen in Olist city names."""
    o_val = "ó" if accented else "o"
    apos_val = "'" if accented else " "
    return _HTML_ENTITY_RE.sub(
        lambda m: o_val if m.group(0).lower() == "&oacute;" else apos_val,
        text,
    )


def normalize_city_py(raw: str | None, strip_state_suffix: bool = True) -> str | None:
    """Pure-Python equivalent of PySpark `src.pipeline.silver.helpers.normalize_city()`."""
    if raw is None:
        return None
    raw_trimmed = _CONTROL_WS_RE.sub(" ", raw).strip()
    if not raw_trimmed:
        return None

    text = raw_trimmed.lower()
    is_contact_garbage = bool(_CONTACT_GARBAGE_RE.search(text))
    text = _decode_html_entities(text, accented=False)
    if strip_state_suffix:
        text = _STATE_PREFIX_DELIM_RE.sub("", text)
        text = _STATE_HYPHEN_SUFFIX_RE.sub("", text)
    text = text.translate(_DIACRITIC_TABLE)
    text = _CITY_SEP_RE.sub(" ", text)
    text = _NON_ALNUM_SPACE_RE.sub("", text)
    words = _MULTI_WS_RE.sub(" ", text).strip()

    if (
        not words
        or is_contact_garbage
        or _DIGITS_ONLY_RE.fullmatch(words)
        or words == "cidade"
        or words in _HIDDEN_MISSING_SET
        or words in _VALID_STATES_LOWER
    ):
        return None
    return words.replace(" ", "")


def fold_text(raw: str) -> str:
    """Fold Portuguese, Vietnamese, and English accents to lowercase ASCII with single spaces."""
    replaced = raw.replace("đ", "d").replace("Đ", "d").replace("º", "o").replace("ª", "a")
    decomposed = unicodedata.normalize("NFD", replaced)
    stripped = "".join(ch for ch in decomposed if unicodedata.category(ch) != "Mn")
    return _MULTI_WS_RE.sub(" ", stripped.lower()).strip()


def fold_key(raw: str) -> str:
    """Return a spaceless lowercase alphanumeric comparison key."""
    return _NON_ALNUM_RE.sub("", fold_text(raw))


def _format_pt_token(token: str, is_first: bool) -> str:
    lower = token.lower()
    if not is_first and lower in _PT_LOWER_PARTICLES:
        return lower
    if "'" in lower:
        head, *rest = lower.split("'")
        head_fmt = head if head == "d" else head.capitalize()
        return "'".join([head_fmt, *(part.capitalize() for part in rest)])
    if "-" in lower:
        return "-".join(
            part if (idx > 0 and part in _PT_LOWER_PARTICLES) else part.capitalize()
            for idx, part in enumerate(lower.split("-"))
        )
    return lower.capitalize()


def format_display_city(raw_city: str, city_norm: str, state_code: str) -> str:
    """Format a user-facing city name, using official accented names for the 27 capitals."""
    state_up = state_code.strip().upper()
    capital = CAPITAL_BY_KEY.get((city_norm, state_up))
    if capital is not None:
        return capital.capital_city

    cleaned = _CONTROL_WS_RE.sub(" ", raw_city).strip()
    cleaned = _decode_html_entities(cleaned, accented=True)
    cleaned = _STATE_PREFIX_DELIM_RE.sub("", cleaned)
    cleaned = re.sub(_STATE_HYPHEN_SUFFIX_RE.pattern, "", cleaned, flags=re.IGNORECASE)
    cleaned = _MULTI_WS_RE.sub(" ", cleaned).strip()
    if not cleaned:
        return city_norm.title()

    words = cleaned.split(" ")
    return " ".join(_format_pt_token(word, is_first=(idx == 0)) for idx, word in enumerate(words))


def damerau_levenshtein(a: str, b: str) -> int:
    """Compute Optimal String Alignment (restricted Damerau-Levenshtein) distance."""
    if a == b:
        return 0
    len_a, len_b = len(a), len(b)
    if len_a == 0:
        return len_b
    if len_b == 0:
        return len_a

    prev2: list[int] | None = None
    prev = list(range(len_b + 1))
    for i in range(1, len_a + 1):
        curr = [i] + [0] * len_b
        ch_a = a[i - 1]
        for j in range(1, len_b + 1):
            ch_b = b[j - 1]
            cost = 0 if ch_a == ch_b else 1
            best = min(
                prev[j] + 1,
                curr[j - 1] + 1,
                prev[j - 1] + cost,
            )
            if prev2 is not None and i > 1 and j > 1 and ch_a == b[j - 2] and a[i - 2] == ch_b:
                best = min(best, prev2[j - 2] + 1)
            curr[j] = best
        prev2 = prev
        prev = curr
    return prev[len_b]


def similarity_score(a: str, b: str) -> float:
    """Return conservative similarity in [0, 1] using min(SequenceMatcher, edit similarity)."""
    if a == b:
        return 1.0
    if not a or not b:
        return 0.0
    seq_ratio = SequenceMatcher(None, a, b).ratio()
    edit_sim = 1.0 - (damerau_levenshtein(a, b) / max(len(a), len(b)))
    return round(min(seq_ratio, edit_sim), 6)


def _format_candidate_options(candidates: Sequence[LocationCandidate]) -> str:
    labels = [
        f"{cand.display_name} ({cand.kind})" if cand.kind != "city" else cand.display_name
        for cand in candidates
    ]
    return ", ".join(labels)


def _build_clarification(
    query: str,
    reason: str,
    candidates: Sequence[LocationCandidate],
) -> str:
    options = _format_candidate_options(candidates)
    if reason == "city_vs_state":
        return f"'{query}' matches both a state and a city: {options}. Which one do you mean?"
    if reason == "multi_state_city":
        return f"'{query}' exists in multiple states: {options}. Please specify a state code."
    return f"'{query}' is ambiguous or uncertain. Did you mean: {options}?"


def _state_candidate(
    state: StateRef,
    *,
    score: float = 1.0,
    match_source: str = "exact",
) -> LocationCandidate:
    return LocationCandidate(
        kind="state",
        canonical_value=state.state_code,
        display_name=state.state_name,
        state_code=state.state_code,
        state_codes=(state.state_code,),
        score=score,
        match_source=match_source,
    )


def _city_candidate(
    city: CityRef,
    *,
    score: float = 1.0,
    match_source: str = "exact",
) -> LocationCandidate:
    return LocationCandidate(
        kind="city",
        canonical_value=city.city_norm,
        display_name=f"{city.display_city}, {city.state_code}",
        state_code=city.state_code,
        state_codes=(city.state_code,),
        score=score,
        match_source=match_source,
        customer_count=city.customer_count,
        seller_count=city.seller_count,
    )


def _region_candidate(
    region: RegionRef,
    *,
    score: float = 1.0,
    match_source: str = "exact",
) -> LocationCandidate:
    return LocationCandidate(
        kind="region",
        canonical_value=region.region,
        display_name=region.region,
        state_code=None,
        state_codes=region.state_codes,
        score=score,
        match_source=match_source,
    )


def _city_sort_key(cand: LocationCandidate) -> tuple[float, int, str, str, str]:
    total = (cand.customer_count or 0) + (cand.seller_count or 0)
    return (-cand.score, -total, cand.kind, cand.state_code or "", cand.canonical_value)


class LocationResolver:
    """Balanced-strict resolver for Brazilian states, regions, and database-backed cities."""

    def __init__(
        self,
        cities: Sequence[CityRef] = (),
        states: Sequence[StateRef] = BRAZIL_STATES,
        *,
        fuzzy_auto_threshold: float = 0.85,
        fuzzy_suggest_threshold: float = 0.75,
        fuzzy_margin: float = 0.05,
        max_suggestions: int = 5,
    ) -> None:
        self.fuzzy_auto_threshold = fuzzy_auto_threshold
        self.fuzzy_suggest_threshold = fuzzy_suggest_threshold
        self.fuzzy_margin = fuzzy_margin
        self.max_suggestions = max_suggestions

        self._states: tuple[StateRef, ...] = tuple(states)
        self._state_by_code: dict[str, StateRef] = {s.state_code.upper(): s for s in self._states}
        self._state_by_name_norm: dict[str, StateRef] = {s.state_name_norm: s for s in self._states}

        if self._states == BRAZIL_STATES:
            self._regions: dict[str, RegionRef] = _REGION_BY_NAME
        else:
            regions_by_name: dict[str, list[str]] = {}
            region_pt_by_name: dict[str, str] = {}
            for state in self._states:
                regions_by_name.setdefault(state.region, []).append(state.state_code)
                region_pt_by_name[state.region] = state.region_pt
            self._regions = {
                name: RegionRef(name, region_pt_by_name[name], tuple(sorted(codes)))
                for name, codes in regions_by_name.items()
            }

        self._cities_by_norm: dict[str, list[CityRef]] = {}
        self._cities_by_key: dict[tuple[str, str], CityRef] = {}
        for city in cities:
            norm = city.city_norm.strip().lower()
            state_code = city.state_code.strip().upper()
            normalized_city = CityRef(
                city_norm=norm,
                state_code=state_code,
                display_city=city.display_city,
                customer_count=city.customer_count,
                seller_count=city.seller_count,
                is_capital=city.is_capital,
            )
            self._cities_by_norm.setdefault(norm, []).append(normalized_city)
            self._cities_by_key[(norm, state_code)] = normalized_city

    @classmethod
    def from_cities(cls, cities: Sequence[CityRef], **kwargs: object) -> LocationResolver:
        """Build a resolver using default `BRAZIL_STATES` and the given city entries."""
        return cls(cities=cities, states=BRAZIL_STATES, **kwargs)  # type: ignore[arg-type]

    @classmethod
    def from_postgres(
        cls,
        settings: Settings | None = None,
        **kwargs: object,
    ) -> LocationResolver:
        """Load `gold.state_ref` and `gold.city_ref` from PostgreSQL and return a resolver."""
        from src.common.db import get_connection

        with get_connection(settings) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        state_code,
                        state_name,
                        state_name_norm,
                        region,
                        region_pt,
                        capital_city,
                        capital_city_norm
                    FROM gold.state_ref
                    ORDER BY state_code;
                    """
                )
                states = [
                    StateRef(
                        state_code=str(row[0]),
                        state_name=str(row[1]),
                        state_name_norm=str(row[2]),
                        region=str(row[3]),
                        region_pt=str(row[4]),
                        capital_city=str(row[5]),
                        capital_city_norm=str(row[6]),
                    )
                    for row in cur.fetchall()
                ]
                cur.execute(
                    """
                    SELECT
                        city_norm,
                        state_code,
                        display_city,
                        customer_count,
                        seller_count,
                        is_capital
                    FROM gold.city_ref
                    ORDER BY customer_count DESC, seller_count DESC, state_code ASC, city_norm ASC;
                    """
                )
                cities = [
                    CityRef(
                        city_norm=str(row[0]),
                        state_code=str(row[1]),
                        display_city=str(row[2]),
                        customer_count=int(row[3]),
                        seller_count=int(row[4]),
                        is_capital=bool(row[5]),
                    )
                    for row in cur.fetchall()
                ]
        resolved_states = states or BRAZIL_STATES
        return cls(cities=cities, states=resolved_states, **kwargs)  # type: ignore[arg-type]

    def _resolve_state_hint(self, raw_hint: str) -> str | None:
        key = fold_key(raw_hint)
        hit = self._match_state_exact(key) if key else None
        return hit.state_code if hit is not None else None

    def _extract_inline_state_hint(self, folded: str) -> tuple[str, str | None]:
        for pattern in (_INLINE_UF_PAREN_RE, _INLINE_UF_DELIM_RE):
            match = pattern.match(folded)
            if not match:
                continue
            head, uf_raw = match.group(1).strip(), match.group(2).upper()
            head_key = fold_key(head)
            if (
                uf_raw in self._state_by_code
                and head_key
                and head_key.upper() not in self._state_by_code
            ):
                return head, uf_raw
        return folded, None

    def _extract_scope_hint(
        self,
        folded: str,
        explicit_scope: Literal["auto", "state", "city", "region"],
    ) -> tuple[str, Literal["state", "city", "region"] | None]:
        for pattern, hinted in _SCOPE_SUFFIX_PATTERNS:
            match = pattern.match(folded)
            if not match:
                continue
            head = match.group(1).strip()
            if head and (explicit_scope == "auto" or explicit_scope == hinted):
                return head, hinted

        for prefix, hinted in _SCOPE_PREFIXES:
            marker = f"{prefix} "
            if folded.startswith(marker):
                rest = folded[len(marker) :].strip()
                if rest and (explicit_scope == "auto" or explicit_scope == hinted):
                    return rest, hinted
        return folded, None

    def _match_region_exact(self, key: str) -> LocationCandidate | None:
        alias_ref = REGION_BY_ALIAS.get(key)
        if alias_ref is None:
            return None
        region = self._regions.get(alias_ref.region)
        if region is None:
            return None
        canonical_keys = {fold_key(region.region), fold_key(region.region_pt)}
        source = "exact" if key in canonical_keys else "alias"
        return _region_candidate(region, score=1.0, match_source=source)

    def _match_state_exact(self, key: str) -> LocationCandidate | None:
        if len(key) == 2 and key.upper() in self._state_by_code:
            return _state_candidate(self._state_by_code[key.upper()], match_source="exact")
        state = self._state_by_name_norm.get(key)
        if state is not None:
            return _state_candidate(state, match_source="exact")
        alias_code = STATE_ALIASES.get(key)
        if alias_code is not None and alias_code in self._state_by_code:
            return _state_candidate(self._state_by_code[alias_code], match_source="alias")
        return None

    def _match_cities_exact(
        self,
        key: str,
        state_filter: str | None,
    ) -> list[LocationCandidate]:
        found: dict[tuple[str, str], LocationCandidate] = {}
        for city in self._cities_by_norm.get(key, ()):
            if state_filter is not None and city.state_code != state_filter:
                continue
            found[(city.city_norm, city.state_code)] = _city_candidate(city, match_source="exact")

        alias_target = CITY_ALIASES.get(key)
        if alias_target is not None:
            alias_norm, alias_state = alias_target
            if state_filter is None or alias_state == state_filter:
                city_obj = self._cities_by_key.get((alias_norm, alias_state))
                if city_obj is not None and (alias_norm, alias_state) not in found:
                    found[(alias_norm, alias_state)] = _city_candidate(
                        city_obj,
                        match_source="alias",
                    )

        return sorted(found.values(), key=_city_sort_key)

    def _score_fuzzy_candidates(
        self,
        key: str,
        *,
        effective_scope: Literal["auto", "state", "city", "region"],
        state_filter: str | None,
    ) -> list[LocationCandidate]:
        max_len_diff = max(2, int(len(key) * 0.35))
        candidates: list[LocationCandidate] = []

        if effective_scope in {"auto", "region"} and state_filter is None:
            for region in self._regions.values():
                best_score = 0.0
                for target in {fold_key(region.region), fold_key(region.region_pt)}:
                    if abs(len(key) - len(target)) > max_len_diff:
                        continue
                    score = similarity_score(key, target)
                    if score > best_score:
                        best_score = score
                if best_score >= self.fuzzy_suggest_threshold:
                    candidates.append(
                        _region_candidate(region, score=best_score, match_source="fuzzy")
                    )

        if effective_scope in {"auto", "state"} and state_filter is None:
            for state in self._states:
                target = state.state_name_norm
                if abs(len(key) - len(target)) > max_len_diff:
                    continue
                score = similarity_score(key, target)
                if score >= self.fuzzy_suggest_threshold:
                    candidates.append(_state_candidate(state, score=score, match_source="fuzzy"))

        if effective_scope in {"auto", "city"}:
            for norm, city_list in self._cities_by_norm.items():
                if abs(len(key) - len(norm)) > max_len_diff:
                    continue
                matching_cities = [
                    c for c in city_list if state_filter is None or c.state_code == state_filter
                ]
                if not matching_cities:
                    continue
                score = similarity_score(key, norm)
                if score >= self.fuzzy_suggest_threshold:
                    for city in matching_cities:
                        candidates.append(_city_candidate(city, score=score, match_source="fuzzy"))

        return sorted(candidates, key=_city_sort_key)

    def resolve(
        self,
        query: str | None,
        *,
        scope: Literal["auto", "state", "city", "region"] = "auto",
        state_hint: str | None = None,
    ) -> LocationResolution:
        """Resolve a user-provided Brazilian location string with strict ambiguity handling."""
        if scope not in _VALID_SCOPES:
            raise ValueError(
                f"Unsupported scope '{scope}'. Expected one of {sorted(_VALID_SCOPES)}."
            )

        raw_query = "" if query is None else query.strip()
        if not raw_query:
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.NOT_FOUND,
                reason="empty_query",
            )

        raw_lower = _CONTROL_WS_RE.sub(" ", raw_query).lower()
        if _CONTACT_GARBAGE_RE.search(raw_lower) or _DIGITS_ONLY_RE.fullmatch(raw_lower):
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.NOT_FOUND,
                reason="invalid_query",
            )

        effective_state_hint: str | None = None
        if state_hint is not None and state_hint.strip():
            effective_state_hint = self._resolve_state_hint(state_hint)
            if effective_state_hint is None:
                return LocationResolution(
                    query=raw_query,
                    status=MatchStatus.NOT_FOUND,
                    reason="invalid_state_hint",
                )

        folded = fold_text(_CONTROL_WS_RE.sub(" ", raw_query))
        folded, inline_uf = self._extract_inline_state_hint(folded)
        effective_scope: Literal["auto", "state", "city", "region"] = scope
        if inline_uf is not None:
            if effective_state_hint is not None and effective_state_hint != inline_uf:
                return LocationResolution(
                    query=raw_query,
                    status=MatchStatus.NOT_FOUND,
                    reason="conflicting_state_hint",
                )
            effective_state_hint = inline_uf
            if scope == "auto":
                effective_scope = "city"

        folded, hinted_scope = self._extract_scope_hint(folded, scope)
        if hinted_scope is not None and scope == "auto" and inline_uf is None:
            effective_scope = hinted_scope

        if effective_state_hint is not None and effective_scope == "auto":
            effective_scope = "city"

        key = fold_key(folded)
        if (
            not key
            or _DIGITS_ONLY_RE.fullmatch(key)
            or key == "cidade"
            or key in _HIDDEN_MISSING_SET
        ):
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.NOT_FOUND,
                reason="invalid_query",
            )

        # Stage 1: Exact and curated alias lookup.
        region_hit = (
            self._match_region_exact(key)
            if effective_scope in {"auto", "region"} and effective_state_hint is None
            else None
        )
        state_hit = (
            self._match_state_exact(key)
            if effective_scope in {"auto", "state"} and effective_state_hint is None
            else None
        )
        city_hits = (
            self._match_cities_exact(key, effective_state_hint)
            if effective_scope in {"auto", "city"}
            else []
        )

        if state_hit is not None and city_hits:
            cands = (state_hit, *city_hits[: max(0, self.max_suggestions - 1)])
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.AMBIGUOUS,
                candidates=cands,
                reason="city_vs_state",
                clarification_prompt=_build_clarification(raw_query, "city_vs_state", cands),
            )
        if region_hit is not None:
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.EXACT,
                resolved=region_hit,
                candidates=(region_hit,),
                reason="exact_match",
            )
        if state_hit is not None:
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.EXACT,
                resolved=state_hit,
                candidates=(state_hit,),
                reason="exact_match",
            )
        if city_hits:
            if len(city_hits) == 1:
                return LocationResolution(
                    query=raw_query,
                    status=MatchStatus.EXACT,
                    resolved=city_hits[0],
                    candidates=(city_hits[0],),
                    reason="exact_match",
                )
            cands = tuple(city_hits[: self.max_suggestions])
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.AMBIGUOUS,
                candidates=cands,
                reason="multi_state_city",
                clarification_prompt=_build_clarification(raw_query, "multi_state_city", cands),
            )

        # Stage 2: Conservative fuzzy lookup when no exact/alias hit exists.
        if len(key) < 4:
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.NOT_FOUND,
                reason="too_short_for_fuzzy",
            )

        fuzzy_hits = self._score_fuzzy_candidates(
            key,
            effective_scope=effective_scope,
            state_filter=effective_state_hint,
        )
        if not fuzzy_hits:
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.NOT_FOUND,
                reason="no_match",
            )

        top_score = fuzzy_hits[0].score
        top_group = [c for c in fuzzy_hits if abs(c.score - top_score) <= _TIE_EPS]
        next_distinct_score = max(
            (c.score for c in fuzzy_hits if c.score < top_score - _TIE_EPS),
            default=0.0,
        )
        limited = tuple(fuzzy_hits[: self.max_suggestions])

        if top_score >= self.fuzzy_auto_threshold:
            if len(top_group) == 1 and (top_score - next_distinct_score) >= self.fuzzy_margin:
                winner = top_group[0]
                return LocationResolution(
                    query=raw_query,
                    status=MatchStatus.FUZZY,
                    resolved=winner,
                    candidates=limited,
                    reason="fuzzy_match",
                    warning=(
                        f"Fuzzy matched '{raw_query}' to '{winner.display_name}' "
                        f"(score={top_score:.2f})."
                    ),
                )
            kinds = {c.kind for c in top_group}
            if {"state", "city"} <= kinds:
                reason = "city_vs_state"
            elif (
                len(top_group) > 1
                and kinds == {"city"}
                and len({c.canonical_value for c in top_group}) == 1
            ):
                reason = "multi_state_city"
            else:
                reason = "close_fuzzy_matches"
            return LocationResolution(
                query=raw_query,
                status=MatchStatus.AMBIGUOUS,
                candidates=limited,
                reason=reason,
                clarification_prompt=_build_clarification(raw_query, reason, limited),
            )

        return LocationResolution(
            query=raw_query,
            status=MatchStatus.AMBIGUOUS,
            candidates=limited,
            reason="low_confidence_fuzzy",
            clarification_prompt=_build_clarification(raw_query, "low_confidence_fuzzy", limited),
        )
