"""Structured JSON logging: one run ID per pipeline execution, written to ``logs/``."""

from __future__ import annotations

import logging
import os
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import structlog

_RUN_ID: str | None = None


def run_id() -> str:
    """Run ID for this process. Inherits ``FRL_RUN_ID`` so one ``make all`` shares one ID."""
    global _RUN_ID
    if _RUN_ID is None:
        _RUN_ID = os.environ.get("FRL_RUN_ID") or (
            datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
        )
    return _RUN_ID


def configure(log_dir: Path, step: str) -> structlog.stdlib.BoundLogger:
    """Configure structlog to emit JSON lines to stderr and ``logs/<run_id>.jsonl``."""
    log_dir.mkdir(parents=True, exist_ok=True)
    handler_file = logging.FileHandler(log_dir / f"{run_id()}.jsonl")
    handler_err = logging.StreamHandler(sys.stderr)
    root = logging.getLogger()
    root.handlers = [handler_file, handler_err]
    root.setLevel(logging.INFO)
    for noisy in ("py4j", "httpx", "httpcore", "mlflow", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.dict_tracebacks,
            structlog.processors.JSONRenderer(sort_keys=True),
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(run_id=run_id(), step=step)
    logger: structlog.stdlib.BoundLogger = structlog.get_logger("frl")
    return logger


def get_logger(**bindings: Any) -> structlog.stdlib.BoundLogger:
    logger: structlog.stdlib.BoundLogger = structlog.get_logger("frl").bind(**bindings)
    return logger
