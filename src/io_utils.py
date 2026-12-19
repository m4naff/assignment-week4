"""Pipeline fayllarının atomik yazılması və strukturlaşdırılmış log."""

from contextlib import contextmanager
from datetime import date
import json
import logging
from pathlib import Path
import tempfile
import time


def validate_day(value):
    day = date.fromisoformat(value)
    if day.isoformat() != value:
        raise ValueError("Tarix YYYY-MM-DD formatında olmalıdır.")
    return day


@contextmanager
def atomic_path(destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".tmp-", delete=False) as stream:
        temporary = Path(stream.name)
    try:
        yield temporary
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)


def write_json(destination, value):
    with atomic_path(destination) as temporary:
        temporary.write_text(json.dumps(value, ensure_ascii=False) + "\n", encoding="utf-8")


def event(workspace, run_id, name, **fields):
    path = (workspace / "logs/pipeline.log").resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(f"week4.pipeline.{path}")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = logging.FileHandler(path, encoding="utf-8")
        formatter = logging.Formatter("%(asctime)sZ %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
        formatter.converter = time.gmtime
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.info(json.dumps({"event": name, "run_id": run_id, **fields}, ensure_ascii=False))
