"""Console + rotating file logging; every line carries the current batch ID."""
import logging
from datetime import datetime
from logging.handlers import RotatingFileHandler

from utils.env import get_env, get_path

_FORMAT = "%(asctime)s | %(levelname)-8s | %(batch_id)s | %(name)s | %(message)s"
_configured = False


class _BatchFilter(logging.Filter):
    batch_id = "-"

    def filter(self, record):
        record.batch_id = _BatchFilter.batch_id
        return True


def set_batch_id(batch_id):
    _BatchFilter.batch_id = batch_id


def setup_logging():
    global _configured
    if _configured:
        return
    log_dir = get_path("LOG_DIR", "logs")
    log_dir.mkdir(parents=True, exist_ok=True)
    level = getattr(logging, get_env("LOG_LEVEL", "INFO").upper(), logging.INFO)

    formatter = logging.Formatter(_FORMAT)
    batch_filter = _BatchFilter()
    handlers = [
        logging.StreamHandler(),
        RotatingFileHandler(
            log_dir / f"etl_{datetime.now():%Y%m%d}.log",
            maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8",
        ),
    ]
    root = logging.getLogger()
    root.setLevel(level)
    for handler in handlers:
        handler.setFormatter(formatter)
        handler.addFilter(batch_filter)
        root.addHandler(handler)
    _configured = True


def get_logger(name):
    setup_logging()
    return logging.getLogger(name)
