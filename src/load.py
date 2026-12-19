"""Gold göstəricilərini SQLite-a yaz."""

from contextlib import closing
import sqlite3

import pyarrow.parquet as pq

from src.io_utils import event, validate_day
from src.transform import gold_stage_path


CREATE_GOLD = """
CREATE TABLE IF NOT EXISTS daily_sensor (
    sensor TEXT NOT NULL,
    day TEXT NOT NULL,
    avg_temp_c REAL NOT NULL,
    max_pm25 REAL NOT NULL CHECK (max_pm25 >= 0),
    hours_over_35 INTEGER NOT NULL CHECK (hours_over_35 BETWEEN 0 AND 24),
    PRIMARY KEY (sensor, day)
)
"""
UPSERT_GOLD = """
INSERT INTO daily_sensor (sensor, day, avg_temp_c, max_pm25, hours_over_35)
VALUES (:sensor, :day, :avg_temp_c, :max_pm25, :hours_over_35)
ON CONFLICT(sensor, day) DO UPDATE SET
    avg_temp_c = excluded.avg_temp_c,
    max_pm25 = excluded.max_pm25,
    hours_over_35 = excluded.hours_over_35
"""


def database_path(workspace):
    return workspace / "gold" / "warehouse.sqlite3"


def load_day(workspace, day, run_id):
    expected = validate_day(day)
    rows = pq.ParquetFile(gold_stage_path(workspace, day)).read().to_pylist()
    if any(row["day"] != expected for row in rows):
        raise ValueError("Gold staging-də başqa günə aid sətir var.")
    params = [{**row, "day": day} for row in rows]
    path = database_path(workspace)
    with closing(sqlite3.connect(path, timeout=15)) as db, db:
        db.execute(CREATE_GOLD)
        db.execute("BEGIN IMMEDIATE")
        before_count = db.execute("SELECT COUNT(*) FROM daily_sensor").fetchone()[0]
        db.executemany(UPSERT_GOLD, params)
        after_count = db.execute("SELECT COUNT(*) FROM daily_sensor").fetchone()[0]
        day_count = db.execute("SELECT COUNT(*) FROM daily_sensor WHERE day = ?", (day,)).fetchone()[0]
    event(workspace, run_id, "load_done", day=day, input_rows=len(params), before_count=before_count,
          after_count=after_count, day_count=day_count)
    return before_count, after_count, day_count
