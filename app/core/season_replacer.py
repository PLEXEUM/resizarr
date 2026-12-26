"""Replace the episode files of a season with a season pack.

Works like replacer.py: the current files stay in place until the pack has been downloaded, and Sonarr replaces
them itself during a manual import.
"""
import json
from typing import Optional

from app.core.radarr_client import ReleaseNotCachedError
from app.core.replacer import (GB, MAX_IMPORT_ATTEMPTS, MAX_MISSING_POLLS, ReplacementError, find_download_id,
                               find_queue_item, find_release, import_was_refused, unexpected_rejections)


async def start_season_replacement(client, record: dict) -> dict:
    """Grab the season pack in `record`, leaving the current files alone. Raises ReplacementError on failure."""
    series_id, season = record["movie_id"], record["season_number"]
    title = record.get("release_title")

    try:
        files = await client.get_season_files(series_id, season)
        if not files:
            raise ReplacementError("This season no longer has any files.")
        if record.get("found_size_gb") and sum(f["size"] for f in files) / GB <= record["found_size_gb"]:
            raise ReplacementError("The current files are already smaller than this release.")

        history = await client.get_grab_history(series_id, season)
        last_grab_id = max((h["id"] for h in history), default=0)

        try:
            await client.grab_release(record["release_guid"], record["indexer_id"])
        except ReleaseNotCachedError:
            release = find_release(await client.search_season(series_id, season), record["release_guid"],
                                   record["indexer_id"], title, record.get("indexer"))
            if not release:
                raise ReplacementError("This release is no longer available. Run a new scan.")
            title = release["title"]
            await client.grab_release(release["guid"], release["indexerId"])
    except ReplacementError:
        raise
    except ReleaseNotCachedError:
        raise ReplacementError("Sonarr could not find this release.")
    except Exception as e:
        raise ReplacementError(f"Sonarr did not accept the release: {str(e).rstrip('.')}.")

    return {
        "episode_file_ids": json.dumps([f["id"] for f in files]),
        "download_id": await find_download_id(lambda: client.get_grab_history(series_id, season), last_grab_id),
        "release_title": title,
    }


async def advance_season_replacement(client, record: dict) -> dict:
    """Move a queued season one step forward. Returns the same kind of result as advance_replacement()."""
    series_id, season = record["movie_id"], record["season_number"]
    original_ids = set(json.loads(record.get("episode_file_ids") or "[]"))
    command_id = record.get("import_command_id")
    fail_count = record.get("fail_count") or 0

    # Look at the files only when no import is running. Halfway through, old files are gone before the new ones exist.
    if command_id and await client.get_command_status(command_id) in ("queued", "started"):
        return {"state": "importing", "import_command_id": command_id}
    item = find_queue_item(await client.get_queue_items(series_id), record)
    if item and item.get("trackedDownloadState") == "importing":
        return {"state": "importing"}

    files = await client.get_season_files(series_id, season)
    remaining = original_ids & {f["id"] for f in files}
    if original_ids and files and not remaining:
        return _completed(files)
    partly_done = files and len(remaining) < len(original_ids)

    if not item:
        if fail_count + 1 < MAX_MISSING_POLLS:
            return {"state": "waiting", "problem": True, "message": "Download not found in Sonarr's queue"}
        if partly_done:
            return _completed(files)
        return {"state": "failed", "message": f"Download is no longer in Sonarr's queue. {_kept(files)}"}

    if not import_was_refused(item):
        return {"state": "waiting"}

    if command_id and fail_count + 1 >= MAX_IMPORT_ATTEMPTS:
        return _completed(files) if partly_done else {
            "state": "failed", "message": f"Sonarr could not import the download. {_kept(files)}"}

    chosen, problem = select_episode_files(
        await client.get_manual_import(item["downloadId"]), series_id, season,
        await client.get_episodes(series_id, season), {f["id"]: f["size"] for f in files if f["id"] in remaining})
    if not chosen:
        return _completed(files) if partly_done else {"state": "failed", "message": f"{problem}. {_kept(files)}"}

    new_command_id = await client.manual_import(chosen, series_id, item["downloadId"])
    return {"state": "importing", "import_command_id": new_command_id, "problem": bool(command_id)}


def select_episode_files(downloaded: list, series_id: int, season: int, episodes: list,
                         current_sizes: dict) -> tuple:
    """Pick the downloaded files that can replace a current file. Returns (files, problem).

    `current_sizes` maps the IDs of the files that may be replaced to their size.
    """
    file_of_episode = {e["id"]: e.get("episodeFileId") for e in episodes}
    chosen, reasons = [], []

    for f in downloaded:
        episode_ids = [e["id"] for e in f.get("episodes") or []]
        if (f.get("series") or {}).get("id") != series_id or f.get("seasonNumber") != season or not episode_ids:
            reasons.append("Sonarr does not match the downloaded files to this season")
            continue
        unexpected = unexpected_rejections(f)
        if unexpected:
            reasons.append(f"Sonarr rejected the download: {'; '.join(unexpected)}")
            continue
        replaces = {file_of_episode.get(i) for i in episode_ids}
        if not replaces <= set(current_sizes):
            reasons.append("The episodes have changed since this was approved")
            continue
        if f.get("size", 0) >= sum(current_sizes[i] for i in replaces):
            reasons.append("The downloaded files are not smaller than the current ones")
            continue
        chosen.append((f, episode_ids, replaces))

    # One current file can hold several episodes. Only replace it if the download has all of them.
    while True:
        covered = {i for _, episode_ids, _ in chosen for i in episode_ids}
        incomplete = {file_id for episode_id, file_id in file_of_episode.items() if episode_id not in covered}
        keep = [c for c in chosen if not c[2] & incomplete]
        if len(keep) == len(chosen):
            break
        reasons.append("The download is missing episodes")
        chosen = keep

    if chosen:
        return [c[0] for c in chosen], None
    return [], reasons[0] if reasons else "The download has no episode files"


def _completed(files: list) -> dict:
    return {"state": "completed", "size": sum(f["size"] for f in files), "quality": main_quality(files)}


def _kept(files: list) -> str:
    return "The original files were kept." if files else "There are no files for this season."


def main_quality(files: list) -> Optional[str]:
    """The quality most of the files have."""
    names = [((f.get("quality") or {}).get("quality") or {}).get("name", "Unknown") for f in files]
    return max(set(names), key=names.count) if names else "Unknown"
