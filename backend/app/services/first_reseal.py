"""Retain the first verified reseal before later pool snapshots overwrite it."""
import json
from datetime import datetime
from pathlib import Path
from functools import lru_cache
from loguru import logger


@lru_cache(maxsize=32)
def read_reseals(day):
    path = Path("data/first-reseals") / f"{day.isoformat()}.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError):
        logger.exception("Cannot read first reseals for {}", day)
        return {}


def observe_reseals(day, rows):
    saved = read_reseals(day)
    additions = {}
    for row in rows:
        code = row.get("stock_code")
        first, last = row.get("first_limit_up_time"), row.get("final_seal_time")
        if (code and code not in saved and row.get("is_final_sealed")
                and row.get("open_count") in (1, "1")
                and isinstance(first, datetime) and isinstance(last, datetime)
                and first.time() < last.time() and "09:30:00" <= last.strftime("%H:%M:%S") <= "15:00:00"):
            additions[code] = last.strftime("%H:%M:%S")
        if code in saved or code in additions:
            row["first_reseal_time"] = saved.get(code) or additions[code]
    if not additions:
        return
    path = Path("data/first-reseals") / f"{day.isoformat()}.json"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps({**saved, **additions}), encoding="utf-8")
        tmp.replace(path)
        saved.update(additions)
    except OSError:
        logger.exception("Cannot save first reseals for {}", day)
