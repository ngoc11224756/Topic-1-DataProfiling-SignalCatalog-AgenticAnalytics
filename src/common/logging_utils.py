"""Structured logging and run-ID helpers for the Olist Lakehouse pipeline."""

from __future__ import annotations

import logging
import os
import time
import uuid
from datetime import datetime, timezone

_LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
_DATE_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def configure_logging(level: str | None = None) -> None:
    """Configure root logging with UTC timestamps (even if handlers already exist)."""
    resolved = (level or os.getenv("LOG_LEVEL", "INFO")).strip().upper()
    candidate = getattr(logging, resolved, logging.INFO)
    numeric_level = candidate if isinstance(candidate, int) else logging.INFO
    root = logging.getLogger()

    formatter = logging.Formatter(_LOG_FORMAT, datefmt=_DATE_FORMAT)
    formatter.converter = time.gmtime

    if not root.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(formatter)
        root.addHandler(handler)
    else:
        for handler in root.handlers:
            handler.setFormatter(formatter)

    root.setLevel(numeric_level)


def get_logger(name: str) -> logging.Logger:
    """Return a module-scoped logger."""
    return logging.getLogger(name)


def generate_run_id(prefix: str = "run") -> str:
    """Generate a unique UTC-timestamped pipeline run identifier."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{prefix}_{ts}_{uuid.uuid4().hex[:8]}"
