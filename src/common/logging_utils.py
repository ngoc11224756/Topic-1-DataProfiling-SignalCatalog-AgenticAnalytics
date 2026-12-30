"""Structured logging, readable console formatting, summary tables, and run-ID helpers."""

from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import os
import signal
import sys
import threading
import time
import uuid
from collections.abc import Iterator, Sequence
from datetime import datetime, timezone
from typing import Any

_LOG_FORMAT = "%(asctime)s %(levelname)-7s [%(short_name)s] %(message)s"
_DATE_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_LOG_CONTEXT: contextvars.ContextVar[dict[str, Any]] = contextvars.ContextVar(
    "_LOG_CONTEXT",
    default={},
)
_JSON_CORE_KEYS: frozenset[str] = frozenset({"ts", "level", "logger", "msg", "exc"})

_NOISY_LOGGERS: tuple[str, ...] = (
    "py4j",
    "py4j.java_gateway",
    "py4j.clientserver",
    "botocore",
    "aiobotocore",
    "urllib3",
    "s3fs",
    "fsspec",
    "yoyo",
    "psycopg",
)

_ANSI_RESET = "\033[0m"
_ANSI_DIM = "\033[2m"
_ANSI_LEVEL_COLORS: dict[int, str] = {
    logging.DEBUG: "\033[90m",  # bright black / gray
    logging.INFO: "\033[36m",  # cyan
    logging.WARNING: "\033[1;33m",  # bold yellow
    logging.ERROR: "\033[1;31m",  # bold red
    logging.CRITICAL: "\033[1;41;37m",  # bold white on red bg
}


def _short_logger_name(name: str) -> str:
    for prefix in ("src.pipeline.", "src.common.", "src."):
        if name.startswith(prefix):
            return name[len(prefix) :]
    return name


def _should_use_color(stream: Any = None) -> bool:
    if os.getenv("NO_COLOR", "").strip():
        return False
    force = os.getenv("FORCE_COLOR", "").strip().lower()
    if force in {"1", "true", "yes"}:
        return True
    target = stream if stream is not None else sys.stderr
    return bool(getattr(target, "isatty", lambda: False)())


class PrettyConsoleFormatter(logging.Formatter):
    """UTC-timestamped, aligned console formatter with optional ANSI severity colors."""

    def __init__(self, use_color: bool = False) -> None:
        super().__init__(_LOG_FORMAT, datefmt=_DATE_FORMAT)
        self.converter = time.gmtime
        self.use_color = use_color

    def format(self, record: logging.LogRecord) -> str:
        record.short_name = _short_logger_name(record.name)
        if not self.use_color:
            return super().format(record)

        ts = self.formatTime(record, self.datefmt)
        color = _ANSI_LEVEL_COLORS.get(record.levelno, "")
        level = f"{color}{record.levelname:<7}{_ANSI_RESET}"
        msg = record.getMessage()
        if record.levelno >= logging.ERROR:
            msg = f"{color}{msg}{_ANSI_RESET}"
        line = (
            f"{_ANSI_DIM}{ts}{_ANSI_RESET} {level} "
            f"{_ANSI_DIM}[{record.short_name}]{_ANSI_RESET} {msg}"
        )
        if record.exc_info:
            line = f"{line}\n{self.formatException(record.exc_info)}"
        if record.stack_info:
            line = f"{line}\n{self.formatStack(record.stack_info)}"
        return line


def get_log_context() -> dict[str, Any]:
    """Return a shallow copy of the current structured logging context."""
    return dict(_LOG_CONTEXT.get())


@contextlib.contextmanager
def bind_log_context(**fields: Any) -> Iterator[None]:
    """Bind structured key-value fields into the current context for JSON log output."""
    merged = dict(_LOG_CONTEXT.get())
    merged.update(fields)
    token = _LOG_CONTEXT.set(merged)
    try:
        yield
    finally:
        _LOG_CONTEXT.reset(token)


class JsonLogFormatter(logging.Formatter):
    """Single-line UTC JSON-lines formatter for production log collectors (ELK/Loki/CloudWatch)."""

    def __init__(self) -> None:
        super().__init__("%(asctime)s %(levelname)s %(message)s", datefmt=_DATE_FORMAT)
        self.converter = time.gmtime

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": self.formatTime(record, self.datefmt),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)

        extra_fields: dict[str, Any] = get_log_context()
        record_fields = getattr(record, "fields", None)
        if isinstance(record_fields, dict):
            extra_fields.update(record_fields)

        for key, value in extra_fields.items():
            if key not in _JSON_CORE_KEYS:
                payload[key] = value

        return json.dumps(payload, ensure_ascii=False)


def configure_logging(
    level: str | None = None,
    log_format: str | None = None,
) -> None:
    """Configure root logging with UTC timestamps, aligned console or JSON output, and noise filtering."""
    resolved_level = (level or os.getenv("LOG_LEVEL", "INFO")).strip().upper()
    candidate = getattr(logging, resolved_level, logging.INFO)
    numeric_level = (
        candidate
        if isinstance(candidate, int) and not isinstance(candidate, bool)
        else logging.INFO
    )
    resolved_fmt = (log_format or os.getenv("LOG_FORMAT", "pretty")).strip().lower()

    root = logging.getLogger()
    if not root.handlers:
        root.addHandler(logging.StreamHandler())

    for handler in root.handlers:
        if resolved_fmt == "json":
            formatter: logging.Formatter = JsonLogFormatter()
        else:
            stream = getattr(handler, "stream", None)
            formatter = PrettyConsoleFormatter(use_color=_should_use_color(stream))
        handler.setFormatter(formatter)

    root.setLevel(numeric_level)

    for noisy in _NOISY_LOGGERS:
        logging.getLogger(noisy).setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    """Return a module-scoped logger."""
    return logging.getLogger(name)


def install_sigterm_handler(component: str = "Pipeline") -> None:
    """Register a main-thread SIGTERM handler that logs cleanly and exits with code 143."""
    if not (hasattr(signal, "SIGTERM") and threading.current_thread() is threading.main_thread()):
        return
    logger = get_logger(__name__)

    def _handle_sigterm(signum: int, _frame: Any) -> None:
        logger.warning("[%s] Received signal %d (SIGTERM); exiting cleanly.", component, signum)
        raise SystemExit(143)

    signal.signal(signal.SIGTERM, _handle_sigterm)


def generate_run_id(prefix: str = "run") -> str:
    """Generate a unique UTC-timestamped pipeline run identifier."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}_{ts}_{uuid.uuid4().hex[:8]}"


def format_summary_table(
    title: str,
    headers: Sequence[str],
    rows: Sequence[Sequence[Any]],
    right_align: set[int] | None = None,
) -> str:
    """Render a compact, aligned ASCII summary table suitable for terminal logs."""
    right_cols = right_align or set()
    str_rows = [[str(cell) for cell in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in str_rows:
        for idx, cell in enumerate(row):
            if idx < len(widths):
                widths[idx] = max(widths[idx], len(cell))

    def _fmt_row(cells: Sequence[str]) -> str:
        parts = [
            cell.rjust(widths[i]) if i in right_cols else cell.ljust(widths[i])
            for i, cell in enumerate(cells)
        ]
        return "| " + " | ".join(parts) + " |"

    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    lines = [title, sep, _fmt_row(headers), sep]
    for idx, row in enumerate(str_rows):
        # Put a separator before a TOTAL footer row if present
        if idx == len(str_rows) - 1 and row and row[0].upper() == "TOTAL" and len(str_rows) > 1:
            lines.append(sep)
        lines.append(_fmt_row(row))
    lines.append(sep)
    return "\n".join(lines)
