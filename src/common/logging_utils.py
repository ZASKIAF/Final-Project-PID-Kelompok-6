import json
import logging
import sys
from datetime import datetime, timezone
from src.common.db import write_event_log


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_data") and isinstance(record.extra_data, dict):
            payload.update(record.extra_data)
        return json.dumps(payload, default=str)


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def log_and_persist(
    logger: logging.Logger,
    level: str,
    component: str,
    step: str,
    message: str,
    run_id: str | None = None,
    http_status: int | None = None,
    retry_count: int | None = None,
    persist: bool = True,
) -> None:
    log_fn = getattr(logger, level.lower(), logger.info)
    log_fn(
        message,
        extra={
            "extra_data": {
                "run_id": run_id,
                "component": component,
                "step": step,
                "http_status": http_status,
                "retry_count": retry_count,
            }
        },
    )
    if persist:
        write_event_log(
            level=level.upper(),
            component=component,
            step=step,
            message=message,
            run_id=run_id,
            http_status=http_status,
            retry_count=retry_count,
        )
