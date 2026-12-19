"""Pipeline logunu və SQLite Gold cədvəlini yoxla."""

import argparse
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from src.io_utils import event
from src.load import database_path


def summarize(workspace):
    with (workspace / "logs/pipeline.log").open(encoding="utf-8") as file:
        log = [json.loads(line.split(" ", 1)[1]) for line in file if line.strip()]
    attempts = [row for row in log if row["event"] == "http_attempt"]
    waits = [row for row in log if row["event"] == "retry_wait"]
    status_counts = Counter(str(row["status"]) for row in attempts)
    retries = sum(row["attempt"] > 1 for row in attempts)
    longest = max(waits, key=lambda row: row["waited_seconds"], default=None)
    with closing(sqlite3.connect(database_path(workspace).as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("SELECT COUNT(*) FROM daily_sensor").fetchone()[0]
        peaks = db.execute("""
            SELECT sensor, day, avg_temp_c, max_pm25, hours_over_35
            FROM daily_sensor
            WHERE hours_over_35 = (SELECT MAX(hours_over_35) FROM daily_sensor)
            ORDER BY day, sensor
        """).fetchall()
    return {
        "requests": len(attempts), "statuses": dict(status_counts), "retries": retries,
        "longest_wait": longest, "gold_rows": rows,
        "peaks": [dict(zip(("sensor", "day", "avg_temp_c", "max_pm25", "hours_over_35"), row))
                  for row in peaks],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, default=Path.cwd())
    parser.add_argument("--record", action="store_true", help="Yekun göstəriciləri pipeline.log-a əlavə et.")
    args = parser.parse_args()
    workspace = args.workspace.resolve()
    data = summarize(workspace)
    if args.record:
        event(workspace, "summary", "gold_summary", **data)
    print(json.dumps(data, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
