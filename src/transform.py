"""Bronze-dan tipli Silver Parquet və günlük Gold göstəriciləri hazırla."""

from collections import defaultdict
from datetime import datetime
from math import fsum, isfinite
import json

import pyarrow as pa
import pyarrow.parquet as pq

from src.io_utils import atomic_path, event, validate_day


PM25_LIMIT = 35
SILVER_SCHEMA = pa.schema([
    ("sensor", pa.string()), ("city", pa.string()), ("ts", pa.timestamp("us")),
    ("day", pa.date32()), ("temp_c", pa.float64()), ("pm25", pa.float64()),
])
GOLD_SCHEMA = pa.schema([
    ("sensor", pa.string()), ("day", pa.date32()), ("avg_temp_c", pa.float64()),
    ("max_pm25", pa.float64()), ("hours_over_35", pa.int32()),
])


def silver_path(workspace, day):
    return workspace / "silver" / f"day={day}" / "readings.parquet"


def gold_stage_path(workspace, day):
    return workspace / "gold" / "staging" / f"day={day}" / "metrics.parquet"


def read_day(workspace, day):
    expected = validate_day(day)
    bronzed = workspace / "bronze" / day
    meta = json.loads((bronzed / "manifest.json").read_text(encoding="utf-8"))
    if meta["day"] != day or meta["page_count"] < 1:
        raise ValueError("Bronze manifesti tələb olunan günə aid deyil.")
    found = {}
    raw_count = 0
    for page in range(1, meta["page_count"] + 1):
        response = json.loads((bronzed / f"page_{page}.json").read_text(encoding="utf-8"))
        if response["page"] != page or response["city"] != meta["city"]:
            raise ValueError(f"Bronze manifesti ilə səhifə uyğun gəlmir: {page}")
        for item in response["items"]:
            raw_count += 1
            ts = datetime.fromisoformat(item["ts"])
            sensor, city = item["sensor"], item["city"]
            temp, pm25 = float(item["temp_c"]), float(item["pm25"])
            if (ts.date() != expected or ts.tzinfo is not None or ts.minute or ts.second or ts.microsecond
                    or not isinstance(sensor, str) or not sensor or city != meta["city"]
                    or not isfinite(temp) or not isfinite(pm25) or pm25 < 0):
                raise ValueError(f"Ölçü tipləri və ya tarix yanlışdır: {item}")
            row = {"sensor": sensor, "city": city, "ts": ts, "day": expected, "temp_c": temp, "pm25": pm25}
            key = (sensor, ts)
            if key in found and found[key] != row:
                raise ValueError(f"Eyni sensor və saat üzrə ziddiyyətli ölçülər var: {key}")
            found[key] = row
    if raw_count != meta["rows"]:
        raise ValueError("Bronze manifestindəki ölçü sayı fayllarla uyğunlaşmır.")
    return list(found.values()), raw_count


def to_gold(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["sensor"], row["day"]].append(row)
    return [
        {"sensor": sensor, "day": day,
         "avg_temp_c": fsum(row["temp_c"] for row in measures) / len(measures),
         "max_pm25": max(row["pm25"] for row in measures),
         "hours_over_35": sum(row["pm25"] > PM25_LIMIT for row in measures)}
        for (sensor, day), measures in sorted(groups.items())
    ]


def write_parquet(destination, rows, schema):
    with atomic_path(destination) as temporary:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), temporary, compression="zstd")


def transform_day(workspace, day, run_id):
    rows, raw_count = read_day(workspace, day)
    daily = to_gold(rows)
    write_parquet(silver_path(workspace, day), rows, SILVER_SCHEMA)
    write_parquet(gold_stage_path(workspace, day), daily, GOLD_SCHEMA)
    event(workspace, run_id, "transform_done", day=day, input_rows=raw_count,
          silver_rows=len(rows), gold_rows=len(daily), duplicates=raw_count - len(rows))
