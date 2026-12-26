"""Progress of running replacements, as reported by Radarr and Sonarr, so it works with any download client."""
import re
from typing import Optional

from app.core.clients import APPS, get_client
from app.core.replacer import find_queue_item
from app.utils.logger import get_logger

logger = get_logger()

GB = 1024 ** 3
ID_FIELD = {"radarr": "movieId", "sonarr": "seriesId"}


async def get_active_downloads(conn) -> dict:
    """Get the progress of every queued replacement."""
    config = conn.execute("SELECT * FROM config WHERE id = 1").fetchone()
    records = [dict(r) for r in conn.execute("SELECT * FROM pending_replacements WHERE status = 'queued'")]
    downloads, errors = [], {}

    for app in APPS:
        app_records = [r for r in records if r["app"] == app]
        client = get_client(config, app) if app_records else None
        if not client:
            continue
        try:
            queue = await client.get_queue_items()
        except Exception as e:
            logger.warning(f"Could not get download progress: {e}")
            errors[app] = f"{client.app_name} is not reachable"
            continue
        for record in app_records:
            items = [i for i in queue if i.get(ID_FIELD[app]) == record["movie_id"]]
            downloads.append({
                "app": app, "movie_id": record["movie_id"], "season_number": record["season_number"],
                "title": record["movie_title"], **describe_download(find_queue_item(items, record), client.app_name)
            })

    return {"downloads": downloads, "errors": errors}


def describe_download(item: Optional[dict], app_name: str) -> dict:
    """Summarize a queue item. For a season pack, every episode reports the size of the whole pack."""
    if not item:
        return {"state": "waiting", "percent": None, "size_gb": None, "seconds_left": None,
                "message": f"Not in {app_name}'s queue yet"}

    size, left = item.get("size") or 0, item.get("sizeleft") or 0
    status = item.get("status")
    message = item.get("errorMessage")

    if status == "completed" or item.get("trackedDownloadState") in ("importPending", "importBlocked", "importing"):
        state, message = "importing", "Downloaded, waiting for import"
    elif status in ("warning", "failed", "downloadClientUnavailable"):
        state = "problem"
        message = message or "The download client reports a problem"
    elif status == "downloading":
        state = "downloading"
    else:
        state = "waiting"
        message = message or ("Paused" if status == "paused" else "Waiting to start")

    return {
        "state": state,
        # Round down, so an unfinished download never shows 100%
        "percent": 100 if state == "importing" else int((size - left) / size * 1000) / 10 if size else 0,
        "size_gb": size / GB if size else None,
        "seconds_left": parse_time_left(item.get("timeleft")) if state == "downloading" else None,
        "message": message,
    }


def parse_time_left(value: Optional[str]) -> Optional[int]:
    """Convert "[days.]hours:minutes:seconds" to seconds."""
    match = re.fullmatch(r"(?:(\d+)\.)?(\d+):(\d+):(\d+)(?:\.\d+)?", value or "")
    if not match:
        return None
    days, hours, minutes, seconds = (int(g or 0) for g in match.groups())
    return days * 86400 + hours * 3600 + minutes * 60 + seconds
