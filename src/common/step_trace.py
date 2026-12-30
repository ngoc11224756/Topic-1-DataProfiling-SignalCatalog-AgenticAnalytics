"""Lưu trace và lỗi của từng bước pipeline, ra file trước rồi mới vào `dq.pipeline_steps`.

File `data/logs/<run_id>.jsonl` được ghi ngay tại từng bước, không cần PostgreSQL, nên vẫn xem được
lỗi khi database hỏng hoặc khi việc nạp bị rollback. Lỗi ghi log chỉ cảnh báo, không dừng pipeline.
"""

from __future__ import annotations

import json
import time
import traceback
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.common.config import Settings
from src.common.db import get_connection
from src.common.logging_utils import get_logger

logger = get_logger(__name__)

MAX_WRITE_FAILURES = 3

# Lỗi ở mỗi khúc do đâu. Đầu vào đã được kiểm tra ở `read`, nên sai từ `compute` là do tính toán.
PHASE_CAUSE: dict[str, str] = {
    "ingest": "data",
    "clean": "calculation",
    "read": "data",
    "compute": "calculation",
    "merge": "merge",
    "load": "database",
    "export": "storage",
    "compare": "calculation",
}

_UPSERT_STEP_SQL = """
    INSERT INTO dq.pipeline_steps (
        run_id, step_no, phase, step_name, status, started_at, finished_at,
        duration_s, rows_out, error_cause, error_type, error_message, error_trace
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (run_id, step_no) DO UPDATE SET
        phase = EXCLUDED.phase,
        step_name = EXCLUDED.step_name,
        status = EXCLUDED.status,
        started_at = EXCLUDED.started_at,
        finished_at = EXCLUDED.finished_at,
        duration_s = EXCLUDED.duration_s,
        rows_out = EXCLUDED.rows_out,
        error_cause = EXCLUDED.error_cause,
        error_type = EXCLUDED.error_type,
        error_message = EXCLUDED.error_message,
        error_trace = EXCLUDED.error_trace
"""


@dataclass
class Step:
    """Một bước đang chạy; code bên trong bước gán `rows_out` khi biết số dòng."""

    no: int
    phase: str
    name: str
    started_at: datetime
    status: str = "RUNNING"
    finished_at: datetime | None = None
    duration_s: float | None = None
    rows_out: int | None = None
    error_cause: str | None = None
    error_type: str | None = None
    error_message: str | None = None
    error_trace: str | None = None


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def error_cause(phase: str, error: BaseException) -> str | None:
    """Lỗi do đâu. Lúc nạp và đọc: sai nội dung là lỗi dữ liệu, còn lại là lỗi đọc ghi file."""
    if not isinstance(error, Exception):
        return None  # người dùng dừng, không phải lỗi
    if phase in {"ingest", "read"} and not isinstance(error, (ValueError, FileNotFoundError)):
        return "storage"
    return PHASE_CAUSE[phase]


def trace_file(run_id: str, settings: Settings) -> Path:
    return settings.lake_dir.parent / "logs" / f"{run_id}.jsonl"


class StepTracer:
    """Theo dõi các bước của một lần chạy.

    `settings=None` thì chỉ in log; `to_database=False` thì chỉ ghi file.
    """

    def __init__(
        self, run_id: str, settings: Settings | None = None, *, to_database: bool = True
    ) -> None:
        self.run_id = run_id
        self.steps: list[Step] = []
        self._settings = settings
        self._to_database = settings is not None and to_database
        self.path = trace_file(run_id, settings) if settings is not None else None
        self._conn: Any = None
        self._write_failures = 0

    @property
    def failed_step(self) -> Step | None:
        return next((step for step in self.steps if step.status == "FAILED"), None)

    @contextmanager
    def step(self, phase: str, name: str) -> Iterator[Step]:
        step = Step(len(self.steps) + 1, phase, name, _utc_now())
        self.steps.append(step)
        self._save(step)
        clock = time.monotonic()
        try:
            yield step
        except BaseException as exc:
            step.status = "FAILED"
            step.error_cause = error_cause(phase, exc)
            step.error_type = type(exc).__name__
            step.error_message = self._clean(str(exc))[:2000]
            step.error_trace = self._clean(traceback.format_exc())[-8000:]
            raise
        else:
            step.status = "SUCCESS"
        finally:
            step.finished_at = _utc_now()
            step.duration_s = round(time.monotonic() - clock, 3)
            self._save(step)
            if step.status == "FAILED":
                logger.error(
                    "[Trace] run_id=%s FAILED cause=%s phase=%s step=%s after %.2fs: %s: %s",
                    self.run_id,
                    step.error_cause,
                    phase,
                    name,
                    step.duration_s,
                    step.error_type,
                    step.error_message,
                )
            else:
                logger.info(
                    "[Trace] run_id=%s phase=%s step=%s rows=%s %.2fs",
                    self.run_id,
                    phase,
                    name,
                    step.rows_out,
                    step.duration_s,
                )

    def record_checks(
        self, checks: Sequence[Mapping[str, object]], phase: str
    ) -> list[dict[str, object]]:
        """Gắn khúc cho kết quả kiểm tra và ghi ngay ra file, trước khi vào PostgreSQL."""
        tagged = [{**chk, "phase": phase} for chk in checks]
        for chk in tagged:
            self._write_file({"event": "check", **chk})
        return tagged

    def _write_file(self, record: Mapping[str, object]) -> None:
        if self.path is None:
            return
        line = json.dumps(
            {"run_id": self.run_id, "logged_at": _utc_now(), **record},
            ensure_ascii=False,
            default=str,
        )
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(self._clean(line) + "\n")
        except OSError as exc:
            logger.warning("[Trace] run_id=%s could not write %s: %s", self.run_id, self.path, exc)
            self.path = None

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception as exc:
                logger.debug("[Trace] closing connection failed: %s", exc)
            self._conn = None

    def _clean(self, text: str) -> str:
        """Bỏ mật khẩu và ký tự NUL (PostgreSQL không nhận) khỏi nội dung lỗi."""
        text = text.replace("\x00", "")
        if self._settings is not None:
            for secret in (
                self._settings.postgres_password,
                self._settings.postgres_agent_password,
                self._settings.minio_password,
            ):
                if secret and len(secret) >= 6:
                    text = text.replace(secret, "***")
        return text

    def _save(self, step: Step) -> None:
        self._write_file({"event": "step", **asdict(step)})
        if not self._to_database or self._write_failures >= MAX_WRITE_FAILURES:
            return
        row = (
            self.run_id,
            step.no,
            step.phase,
            step.name,
            step.status,
            step.started_at,
            step.finished_at,
            step.duration_s,
            step.rows_out,
            step.error_cause,
            step.error_type,
            step.error_message,
            step.error_trace,
        )
        try:
            if self._conn is None:
                self._conn = get_connection(self._settings)
                self._conn.autocommit = True
            with self._conn.cursor() as cur:
                cur.execute(_UPSERT_STEP_SQL, row)
            self._write_failures = 0
        except Exception as exc:
            self._write_failures += 1
            self.close()
            logger.warning(
                "[Trace] run_id=%s could not save step %s/%s: %s",
                self.run_id,
                step.phase,
                step.name,
                exc,
            )
