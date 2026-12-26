"""Replace a movie file without giving up the original first.

1. start_replacement() asks Radarr to grab the chosen release. The current file is not touched.
2. advance_replacement() is called by the poller. Once the download has finished, Radarr normally refuses to
   import it ("Not an upgrade for existing movie file"), so we ask for a manual import. Radarr then removes the
   old file and moves the new one into place itself, using its recycle bin if one is configured.

If the grab, the download or the import check fails, the original file is still there.
"""
import asyncio
import re
from typing import Optional

from app.core.radarr_client import ReleaseNotCachedError
from app.utils.logger import get_logger

logger = get_logger()

GB = 1024 ** 3

# Polls in a row a download may be absent from the queue before it is treated as removed
MAX_MISSING_POLLS = 3
MAX_IMPORT_ATTEMPTS = 3

# Import rejections that are expected when deliberately replacing a file with a smaller one.
# Anything else (sample, wrong movie, unparsable, ...) is left for the user to look at.
EXPECTED_REJECTIONS = ("not an upgrade", "not a quality revision upgrade", "not a custom format upgrade",
                       "not enough free space")


class ReplacementError(Exception):
    """The replacement could not be started. Nothing was changed."""


def find_release(releases: list, guid: Optional[str], indexer_id: Optional[int],
                 title: Optional[str], indexer: Optional[str]) -> Optional[dict]:
    """Find a previously chosen release in fresh search results."""
    for release in releases:
        if guid and release.get("guid") == guid and release.get("indexerId") == indexer_id:
            return release
    for release in releases:
        if title and release.get("title") == title and (not indexer or release.get("indexer") == indexer):
            return release
    return None


async def start_replacement(client, record: dict) -> dict:
    """Grab the release in `record`, leaving the current file alone.

    Returns the values the poller needs to follow the download. Raises ReplacementError if Radarr did not accept
    the release.
    """
    movie_id = record["movie_id"]
    title = record.get("release_title")

    try:
        movie_file = (await client.get_movie(movie_id)).get("movieFile")
        if movie_file and record.get("found_size_gb") and movie_file["size"] / GB <= record["found_size_gb"]:
            raise ReplacementError("The current file is already smaller than this release.")

        history = await client.get_grab_history(movie_id)
        last_grab_id = max((h["id"] for h in history), default=0)

        try:
            if record.get("indexer_id") is None:
                raise ReleaseNotCachedError()
            await client.grab_release(record["release_guid"], record["indexer_id"])
        except ReleaseNotCachedError:
            # Radarr only remembers search results for 30 minutes, so search again
            releases = [r for r in await client.search_for_releases(movie_id)
                        if r.get("mappedMovieId", movie_id) == movie_id]
            release = find_release(releases, record.get("release_guid"),
                                   record.get("indexer_id"), title, record.get("indexer"))
            if not release:
                raise ReplacementError("This release is no longer available. Run a new scan.")
            title = release.get("title")
            await client.grab_release(release["guid"], release["indexerId"])
    except (ReplacementError, ReleaseNotCachedError) as e:
        raise ReplacementError(str(e) or "Radarr could not find this release.")
    except Exception as e:
        raise ReplacementError(f"Radarr did not accept the release: {str(e).rstrip('.')}.")

    return {
        "movie_file_id": movie_file["id"] if movie_file else None,
        "download_id": await find_download_id(lambda: client.get_grab_history(movie_id), last_grab_id),
        "release_title": title,
    }


async def find_download_id(get_history, last_grab_id: int) -> Optional[str]:
    """Get the download client ID of the grab we just made from the grab history."""
    for _ in range(5):
        try:
            grabs = [h for h in await get_history() if h["id"] > last_grab_id]
            if grabs:
                return max(grabs, key=lambda h: h["id"]).get("downloadId")
        except Exception as e:
            logger.warning(f"Could not read grab history: {e}")
        await asyncio.sleep(1)
    return None


async def advance_replacement(client, record: dict) -> dict:
    """Move a queued replacement one step forward.

    Returns {"state": "waiting" | "importing" | "completed" | "failed"} plus "message", "size",
    "quality" and "import_command_id" where relevant.
    """
    movie_file = (await client.get_movie(record["movie_id"])).get("movieFile")
    if movie_file and _is_new_file(movie_file, record):
        return {"state": "completed", "size": movie_file.get("size", 0),
                "quality": movie_file.get("quality", {}).get("quality", {}).get("name", "Unknown")}

    command_id = record.get("import_command_id")
    if command_id and await client.get_command_status(command_id) in ("queued", "started"):
        return {"state": "importing", "import_command_id": command_id}

    item = find_queue_item(await client.get_queue_items(record["movie_id"]), record)
    fail_count = record.get("fail_count") or 0

    if not item:
        if fail_count + 1 >= MAX_MISSING_POLLS:
            return {"state": "failed", "message": "Download is no longer in Radarr's queue. " + _kept(movie_file)}
        return {"state": "waiting", "problem": True, "message": "Download not found in Radarr's queue"}

    if not import_was_refused(item):
        return {"state": "waiting"}

    if command_id and fail_count + 1 >= MAX_IMPORT_ATTEMPTS:
        return {"state": "failed", "message": "Radarr could not import the download. " + _kept(movie_file)}

    import_file, problem = select_import_file(
        await client.get_manual_import(item["downloadId"]), record["movie_id"],
        movie_file["size"] if movie_file else None)
    if problem:
        return {"state": "failed", "message": f"{problem}. {_kept(movie_file)}"}

    new_command_id = await client.manual_import(import_file, record["movie_id"], item["downloadId"])
    return {"state": "importing", "import_command_id": new_command_id, "problem": bool(command_id)}


def import_was_refused(item: dict) -> bool:
    """Radarr and Sonarr add a warning once they have refused an import. Before that they may still import it."""
    return (item.get("trackedDownloadState") in ("importPending", "importBlocked")
            and item.get("trackedDownloadStatus") == "warning")


def unexpected_rejections(file: dict) -> list:
    reasons = [r.get("reason", "") for r in file.get("rejections", [])]
    return [r for r in reasons if not r.lower().startswith(EXPECTED_REJECTIONS)]


def _is_new_file(movie_file: dict, record: dict) -> bool:
    if record.get("movie_file_id"):
        return movie_file["id"] != record["movie_file_id"]
    # Queued by a version that deleted the file first, so there is no ID to compare with
    return abs(movie_file.get("size", 0) / GB - record["current_size_gb"]) > 0.01


def find_queue_item(items: list, record: dict) -> Optional[dict]:
    download_id = (record.get("download_id") or "").lower()
    for item in items:
        if download_id and (item.get("downloadId") or "").lower() == download_id:
            return item
    if not download_id and items:
        # Queued by an older version. The torrent name can differ from the release title in punctuation or extension.
        def plain(title):
            return re.sub(r"[^a-z0-9]", "", (title or "").lower())
        wanted = plain(record.get("release_title"))
        for item in items:
            if wanted and plain(item.get("title")).startswith(wanted):
                return item
        if len({item.get("downloadId") for item in items}) == 1:
            return items[0]
    return None


def _kept(movie_file: Optional[dict]) -> str:
    return "The original file was kept." if movie_file else "There is no file for this movie."


def select_import_file(files: list, movie_id: int, current_size: Optional[int]) -> tuple:
    """Pick the file to import from a finished download. Returns (file, problem)."""
    files = [f for f in files if (f.get("movie") or {}).get("id") == movie_id]
    if not files:
        return None, "The download has no file that Radarr matches to this movie"

    chosen = max(files, key=lambda f: f.get("size", 0))
    unexpected = unexpected_rejections(chosen)
    if unexpected:
        return None, f"Radarr rejected the download: {'; '.join(unexpected)}"
    if current_size and chosen.get("size", 0) >= current_size:
        return None, "The downloaded file is not smaller than the current one"
    return chosen, None
