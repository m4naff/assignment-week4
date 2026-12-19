"""Bir günlük Extract → Transform → Load axınını terminaldan işə sal."""

import argparse
import logging
import math
from pathlib import Path
from uuid import uuid4

from src.extract import DEFAULT_API, extract_day
from src.io_utils import validate_day
from src.load import load_day
from src.retry import DEFAULT_BASE_DELAY, DEFAULT_RETRIES
from src.transform import transform_day


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", help="Tarix, YYYY-MM-DD")
    parser.add_argument("--workspace", type=Path, default=Path.cwd())
    parser.add_argument("--api-url", default=DEFAULT_API)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--timeout", type=float, default=3.0)
    parser.add_argument("--max-retries", type=int, default=DEFAULT_RETRIES)
    parser.add_argument("--base-delay", type=float, default=DEFAULT_BASE_DELAY)
    args = parser.parse_args()
    try:
        validate_day(args.day)
    except ValueError as error:
        parser.error(str(error))
    if (not 0 <= args.max_retries <= 20 or not math.isfinite(args.base_delay) or args.base_delay <= 0
            or not math.isfinite(args.timeout) or args.timeout <= 0):
        parser.error("Timeout və gecikmə müsbət, retry sayı 0–20 olmalıdır.")
    run_id = args.run_id or f"cli-{args.day}-{uuid4().hex[:8]}"
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    extract_day(args.workspace, args.day, run_id, api_url=args.api_url, timeout=args.timeout,
                max_retries=args.max_retries, base_delay=args.base_delay)
    transform_day(args.workspace, args.day, run_id)
    before, after, daily = load_day(args.workspace, args.day, run_id)
    print(f"{args.day} | {run_id} | COUNT(*) {before} → {after} | gün üzrə {daily}")


if __name__ == "__main__":
    main()
