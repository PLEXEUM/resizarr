"""Find season packs that are smaller than the current files of a season in Sonarr.

All sizes in the Sonarr rules are per episode, so one rule works for seasons of any length.
"""
import asyncio
import csv
import io
import json
import re
from datetime import datetime
from typing import Optional

from app.api.pending import approve_record
from app.core.clients import RULES_ID, get_client
from app.core.quality_checker import check_quality
from app.core.scanner import (_active_run, check_quality_threshold, insert_replacement, matches_condition,
                              size_to_gb)
from app.core.season_replacer import main_quality
from app.db.database import get_connection
from app.utils.logger import get_logger

logger = get_logger()

GB = 1024 ** 3
COOLDOWN_DAYS = 90
# Sonarr says this about packs that cannot replace exactly one season of this series
UNUSABLE = ("unknown series", "unable to parse", "multi-season", "partial season", "wrong season", "wrong series")
CSV_FIELDS = ["Season", "Year", "Current Size (GB)", "Current Quality", "Found Size (GB)", "Found Quality",
              "Outcome", "Reason"]


def find_oversized_seasons(series_list: list, rules: dict) -> list:
    """List complete seasons whose average episode size matches the rule, largest first."""
    threshold = size_to_gb(rules["current_size"], rules["current_unit"])
    seasons = []
    for series in series_list:
        # For anime, Sonarr searches every episode separately and keeps going after we stop waiting. That can take
        # 20 minutes per season and slows down all other searches.
        if series.get("seriesType") == "anime":
            continue
        if rules.get("folder_pattern") and not re.search(rules["folder_pattern"], series.get("path", ""), re.I):
            continue
        for season in series.get("seasons", []):
            stats = season.get("statistics") or {}
            episodes = stats.get("totalEpisodeCount", 0)
            # Skip specials, and seasons that are incomplete or still airing
            if not season["seasonNumber"] or not episodes or stats.get("episodeFileCount", 0) < episodes:
                continue
            size_gb = stats.get("sizeOnDisk", 0) / GB
            if matches_condition(size_gb / episodes, rules["current_operator"], threshold):
                number = season["seasonNumber"]
                seasons.append({
                    "id": series["id"], "season": number, "key": f"{series['id']}:{number}",
                    "title": f"{series['title']} - Season {number:02d}", "year": series.get("year"),
                    "rating": (series.get("ratings") or {}).get("value"), "added": series.get("added"),
                    "size_gb": size_gb, "episodes": episodes,
                })
    return sorted(seasons, key=lambda s: s["size_gb"], reverse=True)


def pick_season_pack(releases: list, season: dict, current_quality: str, rules: dict, exclusions: dict,
                     get_quality_name) -> tuple:
    """Pick the smallest season pack that passes every rule. Returns (candidate, reason)."""
    target = size_to_gb(rules["target_size"], rules["target_unit"])
    minimum = size_to_gb(rules.get("min_size") or 0, rules.get("min_size_unit") or "MB")
    language = (rules.get("language") or "Any").lower()

    packs = [r for r in releases
             if r.get("fullSeason") and r.get("size") and r.get("title")
             and r.get("mappedSeriesId") == season["id"] and r.get("mappedSeasonNumber") == season["season"]
             and len(r.get("mappedEpisodeNumbers") or []) >= season["episodes"]
             and not any(word in str(r.get("rejections", [])).lower() for word in UNUSABLE)]
    if not packs:
        return None, "No season packs found"

    reason = None
    for release in sorted(packs, key=lambda r: r["size"]):
        size_gb = release["size"] / GB
        per_episode = size_gb / season["episodes"]
        peers = (release.get("seeders") or 0) + (release.get("leechers") or 0)
        languages = [(lang.get("name") or "").lower() for lang in release.get("languages") or []]
        quality = get_quality_name(release)
        source = ((release.get("quality") or {}).get("quality") or {}).get("source")

        problem = None
        if per_episode < minimum:
            problem = f"{per_episode:.2f}GB per episode is below the minimum size"
        elif not matches_condition(per_episode, rules["target_operator"], target) or size_gb >= season["size_gb"]:
            problem = f"size: needs {rules['target_operator']}{rules['target_size']}{rules['target_unit']} " \
                      f"per episode, found {per_episode:.2f}GB"
        elif peers < (rules.get("min_peers") or 0):
            problem = f"peers: needs ≥{rules['min_peers']}, found {peers}"
        elif language != "any" and language not in languages:
            problem = f"language: needs '{rules['language']}', found '{', '.join(languages) or 'unknown'}'"
        elif quality == "Unknown":
            problem = "unknown quality"
        elif release.get("customFormatScore", 0) < 0:
            problem = "negative custom format score"
        elif any(re.search(e["pattern"], release["title"], re.I) for e in exclusions["title_patterns"]) \
                or any(source == e["source_name"] for e in exclusions["source_types"]):
            problem = "matches one of your Exclude custom formats"
        else:
            allowed, downgrade, quality_reason = check_quality(current_quality, quality, rules["quality_rule"])
            above_minimum, minimum_reason = check_quality_threshold(quality, rules.get("min_quality_threshold"))
            if allowed and above_minimum:
                return {"release": release, "size_gb": size_gb, "quality": quality, "peers": peers,
                        "download_url": release.get("downloadUrl") or release.get("magnetUrl"),
                        "is_downgrade": downgrade}, quality_reason
            problem = f"quality: {minimum_reason if allowed else quality_reason}"
        # Report the first pack that is not simply too small, as that is the closest one
        if reason is None or "minimum size" in reason:
            reason = problem
    return None, f"❌ {reason}"


def next_batch(seasons: list, checked: list, batch_limit: int) -> tuple:
    """Continue where the previous scan stopped. Returns (batch, keys checked so far)."""
    if batch_limit <= 0:
        return seasons, []
    todo = [s for s in seasons if s["key"] not in checked]
    if not todo:
        todo, checked = seasons, []
    batch = todo[:batch_limit]
    return batch, checked + [s["key"] for s in batch]


async def run_season_scan(dry_run: bool = False, batch_limit: int = 0, progress_callback=None,
                          run_id: Optional[str] = None) -> dict:
    """Scan Sonarr. Counterpart of run_resizarr(), which scans Radarr."""
    summary = {"total_movies_processed": 0, "candidates_found": 0, "replacements_queued": 0,
               "replacements_failed": 0, "quality_skipped": 0, "no_releases_found": 0, "pending_approval": 0}
    cancel_event = asyncio.Event() if run_id else None
    if run_id:
        _active_run.update(is_running=True, run_id=run_id, cancel_event=cancel_event, cancelled=False,
                           completed=False, current=0, total=0, current_movie="")

    conn = get_connection()
    try:
        client = get_client(conn.execute("SELECT * FROM config WHERE id = 1").fetchone(), "sonarr")
        rules = conn.execute("SELECT * FROM rules WHERE id = ?", (RULES_ID["sonarr"],)).fetchone()
        if not client or not rules:
            summary["error"] = "Sonarr is not configured" if not client else "No rules configured for Sonarr"
            logger.error(f"{summary['error']}. Aborting run.")
            return summary
        rules = dict(rules)

        conn.execute("DELETE FROM pending_replacements WHERE status = 'pending' AND app = 'sonarr'")
        db_run_id = conn.execute("""
            INSERT INTO run_history (started_at, dry_run, mode, app, total_movies_processed, candidates_found,
                replacements_queued, replacements_failed, quality_skipped, no_releases_found, pending_approval)
            VALUES (?, ?, ?, 'sonarr', 0, 0, 0, 0, 0, 0, 0)
        """, (datetime.utcnow(), int(dry_run), "shrink" if rules["current_operator"] == ">" else "upgrade")).lastrowid
        conn.commit()

        exclusions = client.extract_exclusion_patterns(await client.get_custom_formats())
        seasons = find_oversized_seasons(await client.get_series(), rules)
        summary["candidates_found"] = len(seasons)

        state = conn.execute("SELECT candidate_snapshot FROM run_state WHERE id = ?", (RULES_ID["sonarr"],)).fetchone()
        batch, checked = next_batch(seasons, json.loads(state[0] or "[]") if state else [], batch_limit)
        _save_checked(conn, checked)
        logger.info(f"Found {len(seasons)} oversized seasons, checking {len(batch)}")

        csv_rows = []
        for i, season in enumerate(batch, 1):
            if cancel_event and cancel_event.is_set():
                logger.info(f"Run cancelled by user after {i - 1} seasons")
                _active_run["cancelled"] = True
                break
            if run_id:
                _active_run.update(current=i, total=len(batch), current_movie=season["title"])
            if progress_callback:
                await progress_callback(i, len(batch), season["title"])

            summary["total_movies_processed"] += 1
            logger.info(f"Processing ({i}/{len(batch)}): {season['title']} ({season['size_gb']:.2f} GB)")
            try:
                result = await _check_season(client, conn, season, rules, exclusions, db_run_id, dry_run)
            except Exception as e:
                logger.error(f"Could not check {season['title']}: {e}")
                result = {"count": "quality_skipped", "outcome": "Skipped", "reason": f"❌ {e}"}
                if season["key"] in checked:
                    checked.remove(season["key"])  # try again in the next scan
            summary[result["count"]] += 1
            _save_details(conn, db_run_id, season, result)
            csv_rows.append(_csv_row(season, result))
            await asyncio.sleep(rules.get("operation_delay_seconds") or 0)

        _save_checked(conn, checked)
        conn.execute("""
            UPDATE run_history SET completed_at = ?, total_movies_processed = ?, candidates_found = ?,
                replacements_queued = ?, replacements_failed = ?, quality_skipped = ?, no_releases_found = ?,
                pending_approval = ?, csv_data = ?
            WHERE id = ?
        """, (datetime.utcnow(), summary["total_movies_processed"], summary["candidates_found"],
              summary["replacements_queued"], summary["replacements_failed"], summary["quality_skipped"],
              summary["no_releases_found"], summary["pending_approval"],
              _to_csv(csv_rows) if dry_run else None, db_run_id))
        conn.commit()
        logger.info(f"Sonarr run complete: {summary}")
    except Exception as e:
        logger.error(f"Unexpected error during Sonarr run: {e}")
        summary["error"] = str(e)
    finally:
        if run_id:
            _active_run["completed"] = not _active_run.get("cancelled", False)
            _active_run["is_running"] = False
        conn.close()
    return summary


async def _check_season(client, conn, season: dict, rules: dict, exclusions: dict, db_run_id: int,
                        dry_run: bool) -> dict:
    """Look for a smaller season pack and add or start a replacement."""
    files = await client.get_season_files(season["id"], season["season"])
    season["quality"] = main_quality(files)

    def skipped(reason, count="quality_skipped", **found):
        logger.info(f"Skipped {season['title']}: {reason}")
        return {"count": count, "outcome": "Skipped", "reason": reason, **found}

    recent = conn.execute("""
        SELECT 1 FROM completed_jobs
        WHERE app = 'sonarr' AND movie_id = ? AND season_number = ? AND status IN ('queued', 'completed')
          AND completed_at > datetime('now', ?) LIMIT 1
    """, (season["id"], season["season"], f"-{COOLDOWN_DAYS} days")).fetchone()
    if recent:
        return skipped(f"⏳ Resizarr replaced this within {COOLDOWN_DAYS} days")
    if any(q.get("seasonNumber") == season["season"] for q in await client.get_queue_items(season["id"])):
        return skipped("⏳ Already downloading in Sonarr")

    releases = await client.search_season(season["id"], season["season"])
    pack, reason = pick_season_pack(releases, season, season["quality"], rules, exclusions,
                                    client.get_release_quality_name)
    if not pack:
        return skipped(reason, "no_releases_found" if reason.startswith("No season") else "quality_skipped")

    mode = "dry_run" if dry_run else rules["trigger_logic"]
    record = insert_replacement(
        conn, {"id": season["id"], "title": season["title"], "year": season["year"], "tmdbRating": season["rating"]},
        season["size_gb"], season["quality"], pack, pack["is_downgrade"], mode, db_run_id, "sonarr", season["season"])
    found = {"found_size_gb": pack["size_gb"], "found_quality": pack["quality"], "reason": reason}
    if mode in ("dry_run", "manual"):
        return {"count": "pending_approval", "outcome": "Pending Approval", **found}
    try:
        await approve_record(conn, client, record, mode=mode)
        return {"count": "replacements_queued", "outcome": "Queued", **found}
    except Exception as e:
        return {"count": "replacements_failed", "outcome": "Failed", **found, "reason": f"❌ {e}"}


def _save_checked(conn, checked: list):
    """Remember which seasons were checked, so the next scan continues with the rest."""
    conn.execute("INSERT OR REPLACE INTO run_state (id, candidate_snapshot, last_run_date) "
                 "VALUES (?, ?, datetime('now'))", (RULES_ID["sonarr"], json.dumps(checked)))
    conn.commit()


def _save_details(conn, db_run_id: int, season: dict, result: dict):
    categories = ["processed"]
    if result["outcome"] == "Skipped":
        categories.append("no_releases" if result["count"] == "no_releases_found" else "quality_skipped")
    for category in categories:
        conn.execute("""
            INSERT INTO run_details (run_id, movie_id, movie_title, movie_year, category, current_size_gb,
                current_quality, found_size_gb, found_quality, skip_reason, date_added, tmdb_rating)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (db_run_id, season["id"], season["title"], season["year"], category, season["size_gb"],
              season.get("quality"), result.get("found_size_gb"), result.get("found_quality"),
              result.get("reason"), season["added"], season["rating"]))
    conn.commit()


def _csv_row(season: dict, result: dict) -> dict:
    found = result.get("found_size_gb")
    return dict(zip(CSV_FIELDS, (
        season["title"], season["year"] or "N/A", f"{season['size_gb']:.2f}", season.get("quality"),
        f"{found:.2f}" if found else "N/A", result.get("found_quality") or "N/A", result["outcome"],
        result.get("reason"))))


def _to_csv(rows: list) -> str:
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=CSV_FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()
