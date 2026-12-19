"""Müvəqqəti HTTP xətalarını backoff, jitter və Retry-After ilə idarə et."""

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json
import random
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from src.io_utils import event


RETRIABLE_STATUS = {429, 500, 502, 503, 504}
DEFAULT_RETRIES = 5
DEFAULT_BASE_DELAY = 0.4


def retry_after_seconds(value):
    if not value:
        return 0.0
    try:
        return float(max(0, int(value)))
    except ValueError:
        try:
            target = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return 0.0
        if target.tzinfo is None:
            target = target.replace(tzinfo=timezone.utc)
        return max(0.0, (target - datetime.now(timezone.utc)).total_seconds())


def fetch_json(url, workspace, run_id, day, page, *, timeout, max_retries, base_delay):
    if timeout <= 0 or base_delay <= 0 or not 0 <= max_retries <= 20:
        raise ValueError("Timeout və gecikmə müsbət, retry sayı isə 0–20 olmalıdır.")
    for attempt in range(1, max_retries + 2):
        try:
            with urlopen(url, timeout=timeout) as response:
                status = response.status
                raw = response.read()
        except HTTPError as error:
            status = error.code
            header = error.headers.get("Retry-After")
            error.close()
            failure = error
            retryable = status in RETRIABLE_STATUS
        except (URLError, TimeoutError, ConnectionError) as error:
            status, header, failure, retryable = "transport", None, error, True
        else:
            event(workspace, run_id, "http_attempt", day=day, page=page, attempt=attempt, status=status)
            return json.loads(raw)

        event(workspace, run_id, "http_attempt", day=day, page=page, attempt=attempt, status=status)
        if not retryable or attempt > max_retries:
            event(workspace, run_id, "retry_exhausted", day=day, page=page, attempt=attempt, status=status)
            raise failure

        server_delay = retry_after_seconds(header)
        backoff = min(8.0, base_delay * 2 ** (attempt - 1))
        delay = max(backoff, server_delay) + random.uniform(0, 0.25)
        start = time.monotonic()
        time.sleep(delay)
        event(workspace, run_id, "retry_wait", day=day, page=page, attempt=attempt, status=status,
              retry_after_seconds=round(server_delay, 3),
              requested_seconds=round(delay, 3), waited_seconds=round(time.monotonic() - start, 3))
