"""Günlük oxunuşları səhifələyərək Bronze qatına yüklə."""

from urllib.parse import urlencode

from src.io_utils import event, validate_day, write_json
from src.retry import DEFAULT_BASE_DELAY, DEFAULT_RETRIES, fetch_json


DEFAULT_API = "http://localhost:8000/v1/readings"
PER_PAGE = 20


def iter_pages(api_url, day, workspace, run_id, *, per_page=PER_PAGE, timeout=3.0,
               max_retries=DEFAULT_RETRIES, base_delay=DEFAULT_BASE_DELAY):
    if per_page < 1:
        raise ValueError("Səhifə ölçüsü müsbət tam ədəd olmalıdır.")
    page = 1
    while True:
        query = urlencode({"date": day, "page": page, "per_page": per_page})
        body = fetch_json(f"{api_url}?{query}", workspace, run_id, day, page,
                          timeout=timeout, max_retries=max_retries, base_delay=base_delay)
        items = body.get("items")
        if body.get("page") != page or not isinstance(items, list) or len(items) > per_page:
            raise ValueError(f"API səhifəsinin quruluşu gözlənilən formada deyil: {page}")
        yield page, body
        if len(items) < per_page:
            return
        page += 1


def extract_day(workspace, day, run_id, *, api_url=DEFAULT_API, timeout=3.0,
                max_retries=DEFAULT_RETRIES, base_delay=DEFAULT_BASE_DELAY):
    validate_day(day)
    pages = list(iter_pages(api_url, day, workspace, run_id, timeout=timeout,
                            max_retries=max_retries, base_delay=base_delay))
    city = pages[0][1]["city"]
    if any(body.get("city") != city for _, body in pages):
        raise ValueError("Eyni günün səhifələrində fərqli şəhərlər var.")
    target = workspace / "bronze" / day
    for page, body in pages:
        write_json(target / f"page_{page}.json", body)
    counts = [len(body["items"]) for _, body in pages]
    write_json(target / "manifest.json", {"day": day, "city": city, "page_count": len(pages), "rows": sum(counts)})
    event(workspace, run_id, "extract_done", day=day, city=city, pages=sum(n > 0 for n in counts),
          responses=len(pages), raw_rows=sum(counts))
