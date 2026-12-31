"""Test trace từng bước và so sánh theo tháng (không cần Spark hay PostgreSQL)."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import date
from typing import Any

import pytest

from src.common import step_trace
from src.common.config import PROJECT_ROOT, Settings
from src.common.step_trace import StepTracer, error_cause
from src.dq.month_change import METRICS, check_month_change, month_ends
from src.pipeline.bronze_ingest import RAW_ROW_COUNTS, RAW_TABLES, build_raw_row_checks


def _records(tracer: StepTracer) -> list[dict[str, Any]]:
    assert tracer.path is not None
    return [json.loads(line) for line in tracer.path.read_text(encoding="utf-8").splitlines()]


def test_error_is_in_file_even_when_database_is_down(
    monkeypatch: pytest.MonkeyPatch, make_settings: Callable[..., Settings]
) -> None:
    def _down(_: Settings) -> None:
        raise ConnectionError("database is down")

    monkeypatch.setattr(step_trace, "get_connection", _down)
    tracer = StepTracer("gold_x", make_settings())
    tracer.record_checks([{"rule_name": "merge_row_count", "passed": False}], "merge")
    with pytest.raises(ValueError, match="lost rows"):
        with tracer.step("merge", "customer_signals"):
            raise ValueError("lost rows, password is test_password")

    records = _records(tracer)
    assert records[0]["event"] == "check" and records[0]["phase"] == "merge"
    last = records[-1]
    assert (last["status"], last["phase"], last["error_cause"]) == ("FAILED", "merge", "merge")
    assert "Traceback" in last["error_trace"]
    assert "test_password" not in json.dumps(records)
    assert tracer.clean("secret test_password") == "secret ***"
    assert tracer.failed_step is not None and tracer.failed_step.name == "customer_signals"


def test_error_cause_separates_data_from_calculation() -> None:
    assert error_cause("read", ValueError("duplicate key")) == "data"
    assert error_cause("read", ConnectionError("minio")) == "storage"
    assert error_cause("compute", ValueError("duplicate key")) == "calculation"
    assert error_cause("merge", ValueError("lost rows")) == "merge"
    assert error_cause("load", RuntimeError("pg")) == "database"
    assert error_cause("compute", KeyboardInterrupt()) is None


def test_008_migration_allows_every_phase_and_cause() -> None:
    sql = (PROJECT_ROOT / "migrations" / "008_pipeline_step_trace.sql").read_text(encoding="utf-8")
    for phase, cause in step_trace.PHASE_CAUSE.items():
        assert f"'{phase}'" in sql and f"'{cause}'" in sql


def _month(orders: float, dormant: float = 0.8) -> dict[str, dict[str, float]]:
    return {
        "platform_orders": {"": orders},
        "installment_preference": {"boleto": dormant, "cc_1x": 1 - dormant},
    }


def _check(
    current: dict[str, dict[str, float]], as_of: str, months: list[str], orders: list[float]
) -> dict[str, dict[str, object]]:
    history = {date.fromisoformat(d): _month(n) for d, n in zip(months, orders, strict=True)}
    checks = check_month_change(current, date.fromisoformat(as_of), history)
    return {str(c["rule_name"]).removeprefix("month_change_"): c for c in checks}


def test_month_change_limit_is_largest_change_of_recent_months() -> None:
    months = month_ends("2018-08-31", 6)
    assert months[0] == "2018-02-28" and months[-1] == "2018-07-31"
    orders = [100, 100, 100, 110, 100, 95]  # lệch lớn nhất là +10%
    checks = _check(_month(108), "2018-08-31", months, orders)
    assert checks["platform_orders"]["passed"] is True
    checks = _check(_month(120, 0.7), "2018-08-31", months, orders)
    assert checks["platform_orders"]["passed"] is False
    assert checks["platform_orders"]["severity"] == "P1"
    assert "limit 10.00%" in str(checks["platform_orders"]["details"])
    assert checks["installment_preference"]["passed"] is False
    assert len(checks) == sum(m.alert for m in METRICS) == 12


def test_month_change_needs_history_and_ignores_black_friday_in_limit() -> None:
    few = month_ends("2018-08-31", 4)
    result = _check(_month(500), "2018-08-31", few, [100] * 4)["platform_orders"]
    assert result["passed"] is True and "Not compared" in str(result["details"])

    months = month_ends("2018-01-31", 8)  # 05/2017 tới 12/2017
    orders = [100, 100, 100, 105, 100, 100, 180, 100]
    result = _check(_month(130), "2018-01-31", months, orders)["platform_orders"]
    assert result["passed"] is False and "limit 5.00%" in str(result["details"])


def test_raw_row_count_warns_on_any_difference() -> None:
    assert set(RAW_ROW_COUNTS) == set(RAW_TABLES)
    assert all(c["passed"] for c in build_raw_row_checks(RAW_ROW_COUNTS, "kaggle_v1"))
    half = {**RAW_ROW_COUNTS, "orders": 49_720}
    failed = [c for c in build_raw_row_checks(half, "eval_v1") if not c["passed"]]
    assert [(c["target_table"], c["severity"]) for c in failed] == [("bronze.orders", "P1")]
    assert build_raw_row_checks({}, "sample_v1") == []
