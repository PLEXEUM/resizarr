import json
import csv
import io
import asyncio
import re
from typing import Optional, Dict
from datetime import datetime, timezone

from app.utils.logger import get_logger
from app.core.radarr_client import RadarrClient
from app.core.quality_checker import check_quality
from app.db.database import get_connection
from app.api.pending import add_completed_job
from app.utils.quality_ranking import get_quality_resolution

logger = get_logger()

# Extensions to ignore when checking file sizes
IGNORED_EXTENSIONS = {'.nfo', '.jpg', '.png', '.srt', '.idx', '.sub', '.iso', '.exe'}

# Global tracking for cancellation
_active_run: Dict = {
    "is_running": False,
    "run_id": None,
    "cancel_event": None,
    "cancelled": False,
    "completed": False,
    "current": 0,
    "total": 0,
    "current_movie": ""
}

def get_largest_file(movie: dict) -> Optional[dict]:
    """Get the largest movie file, ignoring excluded extensions."""
    movie_file = movie.get("movieFile")
    if not movie_file:
        return None
    path = movie_file.get("relativePath", "")
    ext = "." + path.rsplit(".", 1)[-1].lower() if "." in path else ""
    if ext in IGNORED_EXTENSIONS:
        return None
    return movie_file

def size_to_gb(size: float, unit: str) -> float:
    """Convert size to GB."""
    if unit == "MB":
        return size / 1024
    return size

def matches_condition(file_size_gb: float, operator: str, threshold_gb: float) -> bool:
    """Check if a file size matches the condition."""
    if operator == ">":
        return file_size_gb > threshold_gb
    elif operator == "<":
        return file_size_gb < threshold_gb
    return False

def extract_proper_guid(release: dict) -> str:
    """Extract the proper GUID format that Radarr expects for downloads."""
    guid = release.get('guid', '')
    if ':' in guid and not guid.startswith('http'):
        return guid
    if guid.startswith('http'):
        match = re.search(r'/(\d+)(?:\.|$)', guid)
        if match and release.get('indexer'):
            return f"{release.get('indexer')}:{match.group(1)}"
    return guid

def extract_quality_value(quality_name: str) -> int:
    """Extract resolution from quality name using the comprehensive ranking system."""
    return get_quality_resolution(quality_name)

def check_quality_threshold(found_quality: str, threshold: str) -> tuple:
    """Check if found quality meets or exceeds the minimum threshold.
    Returns (passed: bool, reason: str)
    """
    if not threshold or threshold == "":
        return True, "No threshold set"
    
    # Unknown quality always fails threshold check
    if found_quality == "Unknown":
        return False, "Unknown quality - cannot verify threshold"

    found_value = extract_quality_value(found_quality)
    threshold_value = extract_quality_value(threshold)
    
    # If threshold can't be parsed, assume it passes (shouldn't happen with valid thresholds)
    if threshold_value == 0:
        return True, f"Could not parse threshold value: {threshold}"
    
    # If found quality can't be parsed, fail the check
    if found_value == 0:
        return False, f"Could not parse found quality: {found_quality}"
    
    if found_value >= threshold_value:
        return True, f"Quality {found_quality} ({found_value}p) meets threshold {threshold} ({threshold_value}p)"
    else:
        return False, f"Quality {found_quality} ({found_value}p) below threshold {threshold} ({threshold_value}p)"

# Cancellation helpers
def get_active_run_id() -> Optional[str]:
    return _active_run.get("run_id") if _active_run.get("is_running") else None

def get_run_progress_data() -> dict:
    return {
        "current": _active_run.get("current", 0),
        "total": _active_run.get("total", 0),
        "movie": _active_run.get("current_movie", ""),
        "cancelled": _active_run.get("cancelled", False),
        "completed": _active_run.get("completed", False)
    }

async def cancel_active_run(run_id: str) -> bool:
    global _active_run
    if not _active_run.get("is_running") or _active_run.get("run_id") != run_id:
        return False
    _active_run["cancelled"] = True
    cancel_event = _active_run.get("cancel_event")
    if cancel_event:
        cancel_event.set()
    return True

async def heal_failed_completed_jobs(client, conn):
    """Recheck completed_jobs rows marked failed and promote any that have
    since completed in Radarr.

    Runs at the start of each non-dry scan. Rows that haven't completed are
    left as failed and retried on the next scan.
    """
    failed_rows = conn.execute("""
        SELECT * FROM completed_jobs
        WHERE status = 'failed'
    """).fetchall()

    if not failed_rows:
        return

    logger.info(f"Healing: rechecking {len(failed_rows)} failed replacement(s)")

    for row in failed_rows:
        movie_id = row["movie_id"]
        movie_title = row["movie_title"]
        original_size_gb = row["current_size_gb"]
        original_quality = row["current_quality"]

        try:
            movie = await client.get_movie(movie_id)
            movie_file = movie.get("movieFile")

            if not movie_file:
                logger.debug(f"Heal: no file yet for '{movie_title}', leaving failed")
                continue

            current_size_gb = movie_file.get("size", 0) / (1024 ** 3)

            current_quality = "Unknown"
            file_quality_wrapper = movie_file.get("quality", {})
            if isinstance(file_quality_wrapper, dict):
                file_quality_obj = file_quality_wrapper.get("quality", {})
                if isinstance(file_quality_obj, dict):
                    current_quality = file_quality_obj.get("name", "Unknown")

            size_changed = abs(current_size_gb - original_size_gb) > 0.01
            quality_changed = (
                current_quality != original_quality
                and current_quality != "Unknown"
            )
            already_completed = (
                row["found_size_gb"] is not None and row["found_size_gb"] > 0
            )

            if not (size_changed or quality_changed or already_completed):
                logger.debug(
                    f"Heal: no change yet for '{movie_title}' "
                    f"({current_size_gb:.2f}GB, {current_quality})"
                )
                continue

            logger.info(
                f"✅ Healed failed replacement for '{movie_title}': "
                f"{original_size_gb:.2f}GB → {current_size_gb:.2f}GB "
                f"({current_quality})"
            )

            completed_at = datetime.utcnow()

            # Promote completed_jobs row
            conn.execute("""
                UPDATE completed_jobs
                SET status = 'completed',
                    completed_at = ?,
                    found_size_gb = ?,
                    found_quality = ?
                WHERE id = ?
            """, (completed_at, current_size_gb, current_quality, row["id"]))

            # Promote matching pending_replacements row (if any)
            conn.execute("""
                UPDATE pending_replacements
                SET status = 'completed',
                    completed_at = ?,
                    found_size_gb = ?,
                    found_quality = ?,
                    error_message = NULL
                WHERE movie_id = ? AND status = 'failed'
            """, (completed_at, current_size_gb, current_quality, movie_id))

            # Credit space saved (failed rows were never counted)
            space_saved = original_size_gb - current_size_gb
            if space_saved > 0:
                conn.execute("""
                    UPDATE stats
                    SET total_space_saved_gb = total_space_saved_gb + ?
                    WHERE id = 1
                """, (space_saved,))

            conn.commit()

        except Exception as e:
            logger.error(f"Heal failed for '{movie_title}': {e}")

async def run_resizarr(
    dry_run: bool = False,
    batch_limit: int = 0,
    progress_callback=None,
    run_id: Optional[str] = None
) -> dict:
    started_at = datetime.utcnow()
    summary = {
        "started_at": started_at.isoformat(),
        "dry_run": dry_run,
        "total_movies_processed": 0,
        "candidates_found": 0,
        "replacements_queued": 0,
        "replacements_failed": 0,
        "quality_skipped": 0,
        "no_releases_found": 0,
        "pending_approval": 0,
        "csv_data": None
    }

    # ========== ADD THESE TRACKING LISTS ==========
    # Track movies for non-dry run details
    quality_skipped_movies = []   # Store (movie_title, year, current_size, current_quality, found_size, found_quality, skip_reason)
    no_releases_movies = []       # Store (movie_title, year, current_size, current_quality)
    processed_movies = []         # Store (movie_title, year, current_size, current_quality)
    # ========== END TRACKING LISTS ==========

    global _active_run
    cancel_event = asyncio.Event() if run_id else None
    if run_id:
        _active_run["is_running"] = True
        _active_run["run_id"] = run_id
        _active_run["cancel_event"] = cancel_event
        _active_run["cancelled"] = False
        _active_run["completed"] = False
        _active_run["current"] = 0
        _active_run["total"] = 0
        _active_run["current_movie"] = ""

    conn = get_connection()
    try:
        # --- CLEAR EXISTING PENDING APPROVALS ---
        # Clear existing pending approvals before new run
        deleted_count = conn.execute("DELETE FROM pending_replacements WHERE status = 'pending'")
        conn.commit()
        logger.info(f"Cleared {deleted_count.rowcount} existing pending approvals before new run")
        # --- END CLEAR BLOCK ---
        
        # Auto-create download_url column if missing
        cursor = conn.execute("PRAGMA table_info(pending_replacements)")
        columns = [row[1] for row in cursor.fetchall()]
        
        if 'download_url' not in columns:
            conn.execute("ALTER TABLE pending_replacements ADD COLUMN download_url TEXT")
            conn.commit()
            logger.info("Added missing 'download_url' column to pending_replacements table")

        if 'mode' not in columns:
            conn.execute("ALTER TABLE pending_replacements ADD COLUMN mode TEXT DEFAULT 'manual'")
            conn.commit()
            logger.info("Added missing 'mode' column to pending_replacements table")

        # Load config
        config = conn.execute("SELECT * FROM config WHERE id = 1").fetchone()
        if not config or not config["radarr_url"] or not config["radarr_api_key"]:
            logger.error("Radarr not configured. Aborting run.")
            summary["error"] = "Radarr not configured"
            return summary

        # Fetch custom formats from Radarr
        client = RadarrClient(config["radarr_url"], config["radarr_api_key"])
        custom_formats = await client.get_custom_formats()
        exclusion_patterns = client.extract_exclusion_patterns(custom_formats)
        logger.info(f"Loaded {len(exclusion_patterns['title_patterns'])} title exclusions and {len(exclusion_patterns['source_types'])} source exclusions from custom formats")

        # If no custom formats found, log a warning but continue
        if not exclusion_patterns['title_patterns'] and not exclusion_patterns['source_types']:
            logger.warning("No custom format exclusions found - WEBRIP/Extras may not be filtered")
        
        # Load rules
        rules_row = conn.execute("SELECT * FROM rules WHERE id = 1").fetchone()
        if not rules_row:
            logger.error("No rules configured. Aborting run.")
            summary["error"] = "No rules configured"
            return summary
        rules = dict(rules_row)

        # New settings (Node.js-inspired improvements)
        delay_seconds = int(rules.get("operation_delay_seconds", 3))
        folder_pattern = rules.get("folder_pattern")

        # Auto-cleanup of stale queued records
        conn.execute("""
            UPDATE pending_replacements 
            SET status = 'pending', queued_at = NULL 
            WHERE status = 'queued' AND queued_at < datetime('now', '-1 hour')
        """)
        conn.commit()

        # Load caches
        profiles_cache = [dict(p) for p in conn.execute("SELECT * FROM quality_profiles_cache").fetchall()]
        run_state = conn.execute("SELECT * FROM run_state WHERE id = 1").fetchone()
        last_processed_id = run_state["last_processed_movie_id"] if run_state else None
        last_processed_index = run_state["last_processed_index"] if run_state else 0
        
        candidate_snapshot_json = run_state["candidate_snapshot"] if run_state else None
        candidate_snapshot = None
        if candidate_snapshot_json:
            try:
                candidate_snapshot = json.loads(candidate_snapshot_json)
                logger.info(f"Loaded snapshot with {len(candidate_snapshot)} candidates from database")
            except json.JSONDecodeError as e:
                logger.error(f"Failed to parse candidate_snapshot: {e}")
                candidate_snapshot = None
        else:
            logger.info("ℹ️ No snapshot found in database, will create new one")

        client = RadarrClient(config["radarr_url"], config["radarr_api_key"])

        # Heal any previously-failed replacements that have since completed
        if not dry_run:
            await heal_failed_completed_jobs(client, conn)

        movies = await client.get_movies()
        logger.info(f"Found {len(movies)} movies")

        # Parse rules
        current_threshold_gb = size_to_gb(rules["current_size"], rules["current_unit"])
        excluded_extensions = json.loads(rules["excluded_extensions"] or "[]")
        min_size_gb = size_to_gb(rules.get("min_size") or 0, rules.get("min_size_unit") or "GB")

        # Insert empty run history record to get an ID
        conn.execute("""
                    INSERT INTO run_history
                    (started_at, total_movies_processed, candidates_found,
                    replacements_queued, replacements_failed, quality_skipped, no_releases_found,
                    pending_approval, dry_run, mode, csv_data)
                    VALUES (?, 0, 0, 0, 0, 0, 0, 0, ?, ?, NULL)
                """, (
                started_at,
                1 if dry_run else 0,
                "shrink" if rules["current_operator"] == ">" else "upgrade"
            ))
       
        # Initialize start_index from database (or 0 if no run_state)
        start_index = last_processed_index if last_processed_index is not None else 0
        
        # Get the run_id for this run
        run_id_from_db = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        logger.info(f"Created run history record with ID: {run_id_from_db}")

        candidates = []

        for movie in movies:
            # No resume_processing needed - snapshot handles everything

            # Folder pattern filter
            if folder_pattern:
                movie_path = movie.get("path", "")
                if not re.search(folder_pattern, movie_path, re.IGNORECASE):
                    continue

            movie_file = get_largest_file(movie)
            if not movie_file:
                continue

            size_gb = movie_file.get("size", 0) / (1024 ** 3)

            # ===== SKIP RECENTLY ADDED FILES =====
            # DISABLED: Radarr's movieFile.dateAdded was reset by a Dropbox remap/rescan,
            # so it reports every file as "added recently". We now use a Resizarr-action
            # cooldown instead (see below). Set to 0 to disable entirely.
            skip_recent_days = 0
            date_added = movie_file.get("dateAdded")
            if skip_recent_days > 0 and date_added:
                try:
                    if date_added.endswith("Z"):
                        date_added = date_added.replace("Z", "+00:00")
                    added_date = datetime.fromisoformat(date_added)
                    days_ago = (datetime.now(timezone.utc) - added_date).days
                    if days_ago < skip_recent_days:
                        logger.debug(f"Skipping {movie.get('title', 'Unknown')} - file added {days_ago} days ago (< {skip_recent_days})")
                        continue
                except Exception as e:
                    logger.warning(f"Could not parse dateAdded for {movie.get('title', 'Unknown')}: {e}")
                    pass

            path = movie_file.get("relativePath", "")
            ext = "." + path.rsplit(".", 1)[-1].lower() if "." in path else ""
            if ext in excluded_extensions:
                continue

            if matches_condition(size_gb, rules["current_operator"], current_threshold_gb):
                candidates.append({
                    "movie": movie,
                    "movie_file": movie_file,
                    "size_gb": size_gb
                })

        logger.info(f"Found {len(candidates)} candidates matching condition")
        # ========== DEBUG: Log filter details ==========
        logger.info(f"Current threshold: {rules['current_operator']} {rules['current_size']}{rules['current_unit']}")
        logger.info(f"Target threshold: {rules['target_operator']} {rules['target_size']}{rules['target_unit']}")
        logger.info(f"Excluded extensions: {excluded_extensions}")
        logger.info(f"Folder pattern: {folder_pattern}")
        # ========== END DEBUG ==========
        
        summary["candidates_found"] = len(candidates)

        # Largest-first sorting (biggest space savings first)
        candidates.sort(key=lambda x: x["size_gb"], reverse=True)

        # ========== NEW CODE: Snapshot-based tracking ==========
        # ========== NEW CODE: Snapshot-based tracking ==========
        if batch_limit > 0 and candidates:
            # Check if we have a snapshot
            if not candidate_snapshot:
                # First run in this cycle - create snapshot of ALL candidate movie IDs
                candidate_snapshot = [c["movie"]["id"] for c in candidates]
                start_index = 0
                logger.info(f"Created new snapshot with {len(candidate_snapshot)} candidates")
            else:
                # We have a snapshot - filter candidates to only those in the snapshot
                # We have a snapshot - filter candidates to only those in the snapshot
                snapshot_ids = set(candidate_snapshot)
                existing_candidates = [c for c in candidates if c["movie"]["id"] in snapshot_ids]

                # Find new candidates (not in snapshot)
                new_candidates = [c for c in candidates if c["movie"]["id"] not in snapshot_ids]

                # Find candidates in snapshot that no longer exist (removed from Radarr or no longer match)
                missing_ids = [cid for cid in candidate_snapshot if cid not in [c["movie"]["id"] for c in candidates]]
                if missing_ids:
                    logger.info(f"Removing {len(missing_ids)} candidates from snapshot that no longer exist")
                    # Rebuild snapshot from existing candidates (only trim, don't reset)
                    candidate_snapshot = [c["movie"]["id"] for c in candidates]
                    snapshot_ids = set(candidate_snapshot)
                    existing_candidates = candidates.copy()
                    new_candidates = []
                    # Only reset if start_index is out of bounds after trimming
                    if start_index >= len(candidate_snapshot):
                        start_index = 0
                        logger.info(f"Reset start_index to 0 after trimming (was out of bounds)")

                if new_candidates:
                    # Add new candidates to the end of the snapshot
                    candidate_snapshot.extend([c["movie"]["id"] for c in new_candidates])
                    existing_candidates.extend(new_candidates)
                    logger.info(f"Added {len(new_candidates)} new candidates to snapshot (total: {len(candidate_snapshot)})")

                candidates = existing_candidates
                logger.info(f"Filtered to {len(candidates)} candidates from snapshot (saved index: {start_index})")

            # Store total count from snapshot for calculating next start
            total_candidates = len(candidate_snapshot)

            # If start_index is beyond the snapshot, reset to 0
            if start_index >= total_candidates:
                start_index = 0
                logger.info(f"Reset start_index to 0 (reached end of snapshot)")

            # Calculate how many candidates we can process in this batch
            remaining = total_candidates - start_index

            # If start_index is beyond the candidate list, reset to 0
            if start_index >= len(candidates):
                start_index = 0
                remaining = total_candidates

            if remaining >= batch_limit:
                # Normal case: process full batch
                end_index = start_index + batch_limit
                candidates = candidates[start_index:end_index]
                next_start = end_index
            else:
                # Wrap-around case: process remaining + some from beginning
                # Process remaining candidates first
                end_index = total_candidates
                first_batch = candidates[start_index:end_index] if start_index < len(candidates) else []
    
                # Then process the first (batch_limit - remaining) from the start
                wrap_count = batch_limit - remaining
                if wrap_count > len(candidates):
                    wrap_count = len(candidates)
                second_batch = candidates[0:wrap_count]
    
                candidates = first_batch + second_batch
                next_start = wrap_count
    
                logger.info(f"Batch wrap-around: processed {len(first_batch)} remaining + {len(second_batch)} from beginning")

            # Store the next start index for the next run
            # If we wrapped around and next_start is 0, we completed a full cycle

            # Save the index, snapshot, AND last_processed_movie_id
            # Use movie_id from the last processed movie (or None if none processed yet)
            last_movie_id = candidates[-1]["movie"]["id"] if candidates else None

            # Serialize the snapshot to JSON
            snapshot_json = json.dumps(candidate_snapshot) if candidate_snapshot else None

            conn.execute("""
                INSERT OR REPLACE INTO run_state (id, last_processed_index, candidate_snapshot, last_run_date, last_processed_movie_id)
                VALUES (1, ?, ?, datetime('now'), ?)
            """, (next_start, snapshot_json, last_movie_id))
            conn.commit()
            logger.info(f"💾 Saved snapshot to database ({len(candidate_snapshot) if candidate_snapshot else 0} candidates, next start: {next_start})")
            
            logger.info(f"Batch processing: {len(candidates)} candidates from index {start_index} to {end_index-1} (next start: {next_start})")

        # ========== END NEW CODE ==========

        csv_rows = []

        for i, candidate in enumerate(candidates):
            if cancel_event and cancel_event.is_set():
                logger.info(f"Run cancelled by user after processing {i} movies")
                summary["cancelled"] = True
                if run_id:
                    _active_run["cancelled"] = True
                break

            if run_id:
                _active_run["current"] = i + 1
                _active_run["total"] = len(candidates)
                _active_run["current_movie"] = candidate["movie"].get("title", "Unknown")

            movie = candidate["movie"]
            movie_id = movie.get("id")
            movie_title = movie.get("title", "Unknown")
            size_gb = candidate["size_gb"]
            summary["total_movies_processed"] += 1

            if progress_callback:
                await progress_callback(i + 1, len(candidates), movie_title)

            logger.info(f"Processing ({i+1}/{len(candidates)}): {movie_title} ({size_gb:.2f} GB)")

            # Try to get quality from the actual movie file first
            current_quality = "Unknown"
            movie_file = movie.get("movieFile")
            if movie_file:
                file_quality_wrapper = movie_file.get("quality", {})
                if isinstance(file_quality_wrapper, dict):
                    file_quality_obj = file_quality_wrapper.get("quality", {})
                    if isinstance(file_quality_obj, dict):
                        current_quality = file_quality_obj.get("name", "Unknown")
    
            # If still unknown, try to infer from filename
            if current_quality == "Unknown" and movie_file:
                filename = movie_file.get("relativePath", "")
                if "1080p" in filename.lower():
                    current_quality = "1080p"
                elif "720p" in filename.lower():
                    current_quality = "720p"
                elif "4k" in filename.lower() or "2160p" in filename.lower():
                    current_quality = "4K"

            # Fallback to quality profile if file quality not found
            if current_quality == "Unknown":
                current_profile_id = movie.get("qualityProfileId")
                if current_profile_id:
                    for profile in profiles_cache:
                        if profile.get("profile_id") == current_profile_id:
                            current_quality = profile.get("profile_name", "Unknown")
                            break
            
            # If still Unknown, skip this movie
            if current_quality == "Unknown":
                logger.info(f"Skipping {movie_title} - Unknown current quality, cannot compare")
                summary["quality_skipped"] += 1
                quality_skipped_movies.append({
                    'title': movie_title,
                    'year': movie.get('year'),
                    'current_size_gb': size_gb,
                    'current_quality': 'Unknown',
                    'found_size_gb': None,
                    'found_quality': None,
                    'skip_reason': '⚠️ Unknown current quality - skipped',
                    'tmdb_rating': movie.get('ratings', {}).get('tmdb', {}).get('value') or movie.get('tmdbRating')
                })
                continue

            # Track processed movie for all runs
            processed_movies.append({
                'title': movie_title,
                'year': movie.get('year'),
                'current_size_gb': size_gb,
                'current_quality': current_quality,
                'date_added': movie.get('added'),
                'tmdb_rating': movie.get('ratings', {}).get('tmdb', {}).get('value') or movie.get('tmdbRating')
            })

            already_queued = await client.check_existing_replacement(movie_id)
            if already_queued and rules["trigger_logic"] == "auto":
                logger.info(f"Skipping {movie_title} - replacement actively in Radarr queue")
                summary["quality_skipped"] += 1  # Count it as skipped
                # Track it
                quality_skipped_movies.append({
                    'title': movie_title,
                    'year': movie.get('year'),
                    'current_size_gb': size_gb,
                    'current_quality': current_quality,
                    'found_size_gb': None,
                    'found_quality': None,
                    'skip_reason': '⏳ Already in Radarr queue (waiting for completion or 24h cooldown)',
                    'tmdb_rating': movie.get('ratings', {}).get('tmdb', {}).get('value') or movie.get('tmdbRating')
                })
                continue

            # ===== SKIP IF RESIZARR RESIZED THIS MOVIE IN THE PAST 90 DAYS =====
            # Uses Resizarr's own completed_jobs history instead of Radarr's
            # (unreliable) movieFile.dateAdded field.
            resizarr_cooldown_days = 90
            if resizarr_cooldown_days > 0:
                recently_resized = conn.execute("""
                    SELECT 1 FROM completed_jobs
                    WHERE movie_id = ?
                      AND status IN ('queued', 'completed')
                      AND completed_at > datetime('now', ?)
                    LIMIT 1
                """, (movie_id, f'-{resizarr_cooldown_days} days')).fetchone()
                if recently_resized:
                    logger.info(f"Skipping {movie_title} - Resizarr resized this within {resizarr_cooldown_days} days")
                    summary["quality_skipped"] += 1
                    quality_skipped_movies.append({
                        'title': movie_title,
                        'year': movie.get('year'),
                        'current_size_gb': size_gb,
                        'current_quality': current_quality,
                        'found_size_gb': None,
                        'found_quality': None,
                        'skip_reason': f'⏳ Resizarr resized this within {resizarr_cooldown_days} days',
                        'tmdb_rating': movie.get('ratings', {}).get('tmdb', {}).get('value') or movie.get('tmdbRating')
                    })
                    continue

            target_threshold_gb = size_to_gb(rules["target_size"], rules["target_unit"])
            min_peers = rules.get("min_peers", 0)
            preferred_language = rules.get("language", "Any")

            releases = await client.search_for_releases(movie_id)

            # === MATCH BY TMDB ID OR TITLE (hybrid - captures more releases) ===
            movie_tmdb_id = movie.get("tmdbId")
            movie_title = movie.get("title", "")
            movie_year = str(movie.get("year", ""))
            original_count = len(releases)
       
            tmdb_matched = []
            title_matched = []
            no_tmdb_id = []
            wrong_tmdb_id = []

            for release in releases:
                release_tmdb = release.get("tmdbId")
                release_title = release.get("title", "")
    
                # Check TMDB match first (most reliable)
                if movie_tmdb_id and release_tmdb == movie_tmdb_id:
                    tmdb_matched.append(release)
                # Check title match (catches releases without TMDB IDs)
                elif movie_title and re.sub(r'[^a-z0-9]', '', movie_title.lower()) in re.sub(r'[^a-z0-9]', '', release_title.lower()):
                    title_matched.append(release)
                else:
                    # Track why releases were filtered
                    if not release_tmdb:
                        no_tmdb_id.append(release)
                    else:
                        wrong_tmdb_id.append(release)
            
            # Log ONLY if we have releases without TMDB IDs or wrong TMDB IDs
            if no_tmdb_id or wrong_tmdb_id:
                logger.info(f"🔍 Release mismatch for '{movie_title}': {len(tmdb_matched)} TMDB matches, {len(title_matched)} title matches, {len(no_tmdb_id)} no TMDB ID, {len(wrong_tmdb_id)} wrong TMDB ID")
                # Log first 3 titles without TMDB IDs as examples
                if no_tmdb_id:
                    sample_titles = [r.get('title', 'Unknown')[:50] for r in no_tmdb_id[:3]]
                    logger.info(f"   📌 Sample releases without TMDB ID: {', '.join(sample_titles)}")
                if wrong_tmdb_id:
                    sample_titles = [r.get('title', 'Unknown')[:50] for r in wrong_tmdb_id[:3]]
                    logger.info(f"   📌 Sample releases with wrong TMDB ID: {', '.join(sample_titles)}")


            # STRICT TMDB-FIRST: If any TMDB matches exist, trust them exclusively.
            # Title matches are ONLY a fallback when there are zero TMDB matches.
            # This prevents short/common titles (e.g. "Falling") from substring-matching
            # unrelated releases (e.g. "Falling into Place 2026").
            if tmdb_matched:
                releases = tmdb_matched
                if title_matched:
                    logger.info(f"Dropped {len(title_matched)} title-only matches for '{movie_title}' (using {len(tmdb_matched)} TMDB matches)")
                logger.info(f"Kept {len(releases)} of {original_count} releases for '{movie_title}' ({len(tmdb_matched)} TMDB matches)")
            elif title_matched:
                # No TMDB matches at all - fall back to title matches only
                releases = title_matched
                logger.info(f"No TMDB matches, using {len(title_matched)} title matches for '{movie_title}' (of {original_count} total)")
            else:
                # No TMDB and no title matches - skip this movie entirely (no random grabs)
                releases = []
                logger.info(f"No TMDB or title matches for '{movie_title}' - skipping (of {original_count} total)")
            
            # Filter out releases that Radarr couldn't parse
            releases = [r for r in releases if "Unable to parse release" not in r.get("rejections", [])]
            releases = [r for r in releases if "Unknown Movie" not in str(r.get("rejections", []))]
            
            # Filter for valid releases (has title AND size > 0)
            valid_releases = [r for r in releases if r.get('title') and r.get('size', 0) > 0]

            # Initialize variables for CSV logging
            candidate_releases = []
            found_size_gb = None
            found_quality = None
            is_downgrade = False
            reason = ""
            should_proceed = False

            if not valid_releases:
                summary["no_releases_found"] += 1
                no_releases_movies.append({
                    'title': movie_title,
                    'year': movie.get('year'),
                    'current_size_gb': size_gb,
                    'current_quality': current_quality,
                    'tmdb_rating': movie.get('ratings', {}).get('tmdb', {}).get('value') or movie.get('tmdbRating')
                })
                logger.info(f"No valid releases found for: {movie_title}")
            else:
                # Build candidate releases
                for release in valid_releases:
                    release_size_gb = release.get("size", 0) / (1024 ** 3)
    
                    # Skip releases smaller than minimum file size
                    if release_size_gb < min_size_gb:
                        continue

                    # Skip releases with low custom score (ignored by Radarr)
                    custom_score = release.get("customFormatScore", 0)
                    if custom_score < 0:
                        logger.debug(f"Skipping release with negative custom score: {custom_score} - {release.get('title', 'Unknown')}")
                        continue

                    # Skip releases with "Extras." pattern (common for extras releases)
                    title = release.get("title", "")
                    if "Extras." in title or "extras." in title:
                        logger.debug(f"Skipping Extras release: {title}")
                        continue
    
                    peers = (release.get("seeders", 0) + release.get("leechers", 0) or
                        release.get("peers", 0) or release.get("peerCount", 0))

                    languages = release.get("languages", [])
                    release_language = (languages[0].get("name", "Unknown")
                                        if languages and isinstance(languages[0], dict) else "Unknown")

                    if matches_condition(release_size_gb, rules["target_operator"], target_threshold_gb):
                        if peers < min_peers:
                            continue
                        if preferred_language.lower() != "any" and preferred_language.lower() not in release_language.lower():
                            continue

                        release_quality = client.get_release_quality_name(release)
                        if release_quality == "Unknown":
                            continue  # Skip releases with unknown quality
                        
                        # Check custom format exclusions
                        skip_release = False

                        # Check title patterns
                        for exclusion in exclusion_patterns['title_patterns']:
                            pattern = exclusion['pattern']
                            if re.search(pattern, release.get('title', ''), re.IGNORECASE):
                                logger.debug(f"Skipping {release.get('title', 'Unknown')} - matches exclusion: {exclusion['format_name']}")
                                skip_release = True
                                break

                        # Check source types
                        if not skip_release:
                            quality_obj = release.get('quality', {})
                            quality_info = quality_obj.get('quality', {})
                            source_value = quality_info.get('source')
    
                            for exclusion in exclusion_patterns['source_types']:
                                if source_value == exclusion['source_name']:
                                    logger.debug(f"Skipping {release.get('title', 'Unknown')} - matches exclusion: {exclusion['format_name']} (source: {source_value})")
                                    skip_release = True
                                    break

                        if skip_release:
                            continue  # Skip this release entirely
                        
                        # Check if freeleech is in indexerFlags
                        indexer_flags = release.get("indexerFlags", [])
                        is_freeleech = "G_Freeleech" in indexer_flags or "Freeleech" in str(indexer_flags)

                        candidate_releases.append({
                            "release": release,
                            "size_gb": release_size_gb,
                            "quality": release_quality,
                            "guid": release.get("guid"),
                            "download_url": release.get("downloadUrl") or release.get("magnetUrl"),
                            "peers": peers,
                            "language": release_language,
                            "freeleech": is_freeleech
                        })

                if not candidate_releases:
                    summary["quality_skipped"] += 1

                    # Only consider releases with KNOWN quality (ignore Unknown)
                    known_quality_releases = [r for r in valid_releases if client.get_release_quality_name(r) != "Unknown" and r.get("customFormatScore", 0) >= 0]

                    if known_quality_releases:
                        # Score each release by how many filters it fails (lower is better)
                        def calculate_failure_count(release):
                            failures = 0
                            release_size_gb = release.get("size", 0) / (1024 ** 3)
            
                            # Check size
                            if not matches_condition(release_size_gb, rules["target_operator"], target_threshold_gb):
                                failures += 1
            
                            # Check peers
                            peers = (release.get("seeders", 0) + release.get("leechers", 0) or
                                    release.get("peers", 0) or release.get("peerCount", 0))
                            if min_peers > 0 and peers < min_peers:
                                failures += 1
            
                            # Check language
                            languages = release.get("languages", [])
                            release_language = (languages[0].get("name", "Unknown")
                                               if languages and isinstance(languages[0], dict) else "Unknown")
                            if preferred_language.lower() != "any" and preferred_language.lower() not in release_language.lower():
                                failures += 1
            
                            # Check quality threshold
                            release_quality = client.get_release_quality_name(release)
                            min_quality_threshold = rules.get("min_quality_threshold")
                            if release_quality and release_quality != "Unknown" and min_quality_threshold and min_quality_threshold != "":
                                threshold_passed, _ = check_quality_threshold(release_quality, min_quality_threshold)
                                if not threshold_passed:
                                    failures += 1
            
                            return failures
        
                        # Sort by: fewest failures first, then smallest size
                        known_quality_releases.sort(key=lambda r: (calculate_failure_count(r), r.get("size", 0)))
                        smallest_release = known_quality_releases[0]
                        smallest_release_size = smallest_release.get("size", 0) / (1024 ** 3) if smallest_release else None
                        smallest_release_quality = client.get_release_quality_name(smallest_release)

                        # Get closest release details
                        closest_peers = (smallest_release.get("seeders", 0) + smallest_release.get("leechers", 0) or 
                                        smallest_release.get("peers", 0))
                        languages = smallest_release.get("languages", [])
                        closest_language = (languages[0].get("name", "Unknown") if languages and isinstance(languages[0], dict) else "Unknown")
                    else:
                        # No releases with known quality at all
                        smallest_release = None
                        smallest_release_size = None
                        smallest_release_quality = None
                        closest_peers = None
                        closest_language = None

                    # Build filter status - ONLY show failures with emoji prefix
                    failed_filters = []

                    # Size check on closest release (only if there was a known-quality release)
                    if smallest_release_size is not None:
                        size_passes = matches_condition(smallest_release_size, rules["target_operator"], target_threshold_gb)
                        if not size_passes:
                            size_needs = f"{rules['target_operator']}{rules['target_size']}{rules['target_unit']}"
                            failed_filters.append(f"size: needs {size_needs}, found {smallest_release_size:.1f}GB")
    
                    # Peers check on closest release
                    if min_peers > 0 and closest_peers is not None:
                        peers_passes = closest_peers >= min_peers
                        if not peers_passes:
                            failed_filters.append(f"peers: needs ≥{min_peers}, found {closest_peers}")
    
                    # Language check on closest release
                    if preferred_language.lower() != "any" and closest_language:
                        lang_passes = preferred_language.lower() in closest_language.lower()
                        if not lang_passes:
                            failed_filters.append(f"language: needs '{preferred_language}', found '{closest_language}'")
    
                    # Quality threshold check on closest release
                    if smallest_release_quality and smallest_release_quality != "Unknown":
                        min_quality_threshold = rules.get("min_quality_threshold")
                        if min_quality_threshold and min_quality_threshold != "":
                            threshold_passed, threshold_reason = check_quality_threshold(smallest_release_quality, min_quality_threshold)
                            if not threshold_passed:
                                failed_filters.append(f"quality: {threshold_reason}")
    
                    # Build the skip reason with emoji prefix
                    if failed_filters:
                        skip_reason = "❌ " + " | ❌ ".join(failed_filters)
                    else:
                        # Show the closest release even if it failed size
                        if smallest_release_size is not None:
                            skip_reason = f"❌ no matching release (closest: {smallest_release_size:.1f}GB)"
                        else:
                            skip_reason = "❌ no releases found"

                    quality_skipped_movies.append({
                        'title': movie_title,
                        'year': movie.get('year'),
                        'current_size_gb': size_gb,
                        'current_quality': current_quality,
                        'found_size_gb': smallest_release_size,
                        'found_quality': smallest_release_quality,
                        'skip_reason': skip_reason,
                        'tmdb_rating': movie.get('ratings', {}).get('tmdb', {}).get('value') or movie.get('tmdbRating') 
                    })
                    logger.info(f"No suitable releases found for: {movie_title} - {skip_reason}")
                
                else:
                    logger.info(f"[CANDIDATE FOUND] {movie_title} has {len(candidate_releases)} candidate releases")
                    
                    # Sort by size first (smallest first), then freeleech as tie-breaker
                    candidate_releases.sort(key=lambda x: (
                        x["size_gb"],
                        0 if x.get("freeleech", False) else 1
                    ))
                    
                    # Find the smallest candidate that passes ALL checks
                    best_candidate = None
                    found_size_gb = None
                    found_quality = None
                    reason = ""
                    is_downgrade = False
                    
                    for candidate in candidate_releases:
                        candidate_quality = candidate["quality"]
                        candidate_size = candidate["size_gb"]
                        
                        # Check quality rule
                        is_allowed, is_downgrade, reason = check_quality(
                            current_quality, candidate_quality, rules["quality_rule"]
                        )
                        
                        # Check quality threshold
                        threshold_passed = True
                        threshold_reason = "No threshold set"
                        min_quality_threshold = rules.get("min_quality_threshold")
                        if min_quality_threshold and min_quality_threshold != "":
                            threshold_passed, threshold_reason = check_quality_threshold(candidate_quality, min_quality_threshold)
                        
                        # Log this candidate
                        status = "✅ PASSED" if (is_allowed and threshold_passed) else "❌ FAILED"
                        logger.info(f"   Candidate: {candidate_size:.2f}GB | {candidate_quality} | {status} | {reason} | {threshold_reason}")
                        
                        # If both pass, use this candidate (it's the smallest that passes)
                        if is_allowed and threshold_passed:
                            best_candidate = candidate
                            found_size_gb = candidate_size
                            found_quality = candidate_quality
                            logger.info(f"✅ Selected smallest candidate that passes: {found_size_gb:.2f}GB | {found_quality}")
                            break
                    
                    # If no candidate passed all checks, skip this movie
                    if best_candidate is None:
                        logger.info(f"[{rules['trigger_logic'].upper()}] No candidate passed quality and threshold checks - Skipping")
                        summary["quality_skipped"] += 1
                        closest = candidate_releases[0] if candidate_releases else None
                        quality_skipped_movies.append({
                            'title': movie_title,
                            'year': movie.get('year'),
                            'current_size_gb': size_gb,
                            'current_quality': current_quality,
                            'found_size_gb': closest["size_gb"] if closest else None,
                            'found_quality': closest["quality"] if closest else None,
                            'skip_reason': f"No candidate passed quality checks (closest: {closest['size_gb']:.2f}GB, {closest['quality']})" if closest else "No candidates available",
                            'tmdb_rating': movie.get('ratings', {}).get('tmdb', {}).get('value') or movie.get('tmdbRating')
                        })
                        continue
                    
                    # === DETERMINE MODE-SPECIFIC BEHAVIOR ===
                    if rules["trigger_logic"] == "auto":
                        # Auto mode: queue automatically since quality already passed
                        should_proceed = True
                        logger.info(f"[AUTO MODE] Quality check passed: {reason} - Will queue automatically")
                    elif rules["trigger_logic"] == "quality_match":
                        # Quality match mode: queue since quality already passed
                        should_proceed = True
                        logger.info(f"[QUALITY MATCH] Quality check passed: {reason} - Will queue automatically")
                    else:  # Manual mode
                        should_proceed = True
                        logger.info(f"[MANUAL MODE] Quality check passed: {reason} - Will add to pending approvals")

            # ========== DRY RUN CSV LOGGING ==========
            if dry_run:
                # Determine outcome for CSV
                if not valid_releases:
                    outcome = "No Releases Found"
                    quality_decision = "No releases available"
                    found_size_display = "N/A"
                    found_quality_display = "N/A"
                    is_downgrade_display = "N/A"
                elif not candidate_releases:
                    outcome = "Quality Skipped"
                    quality_decision = "No releases matched size/peers/language filters"
                    found_size_display = "N/A"
                    found_quality_display = "N/A"
                    is_downgrade_display = "N/A"
                else:
                    found_size_display = f"{found_size_gb:.2f}"
                    found_quality_display = found_quality
                    is_downgrade_display = "Yes" if is_downgrade else "No"
                    
                    if not should_proceed:
                        outcome = "Quality Skipped"
                        quality_decision = reason
                    else:
                        outcome = "Pending Approval"
                        quality_decision = reason
                        # In dry-run, insert into pending_replacements for preview
                        proper_guid = extract_proper_guid(best_candidate.get("release", {}))
                        release = best_candidate.get("release", {})
                        tmdb_rating = movie.get("ratings", {}).get("tmdb", {}).get("value") or movie.get("tmdbRating")
                        
                        conn.execute("""
                            INSERT INTO pending_replacements
                            (movie_id, movie_title, movie_year, current_size_gb, current_quality,
                             found_size_gb, found_quality, quality_downgrade, status,
                             release_guid, download_url, mode, indexer, seeders, release_title, tmdb_rating, run_id)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, 'dry_run', ?, ?, ?, ?, ?)
                        """, (
                            movie_id, movie_title, movie.get("year"), size_gb, str(current_quality),
                            found_size_gb, str(found_quality), 1 if is_downgrade else 0,
                            proper_guid, best_candidate.get("download_url"),
                            release.get("indexer"), best_candidate.get("peers", 0), release.get("title"), tmdb_rating,
                            run_id_from_db
                        ))
                        conn.commit()
                        summary["pending_approval"] += 1
                
                csv_rows.append({
                    "Movie": movie_title,
                    "Year": movie.get('year', 'N/A'),
                    "Current Size (GB)": f"{size_gb:.2f}",
                    "Current Quality": current_quality,
                    "Found Size (GB)": found_size_display,
                    "Found Quality": found_quality_display,
                    "Outcome": outcome,
                    "Quality Decision": quality_decision,
                    "Is Downgrade": is_downgrade_display,
                    "Mode": rules["trigger_logic"]
                })
                
                # Skip all actual operations in dry run
                continue
            # ========== END DRY RUN CSV LOGGING ==========

            # ========== ACTUAL OPERATIONS (ONLY for non-dry runs) ==========
            if not should_proceed:
                continue

            if rules["trigger_logic"] == "manual":
                proper_guid = extract_proper_guid(best_candidate.get("release", {}))
                release = best_candidate.get("release", {})

                tmdb_rating = movie.get("ratings", {}).get("tmdb", {}).get("value") or movie.get("tmdbRating")

                conn.execute("""
                    INSERT INTO pending_replacements
                    (movie_id, movie_title, movie_year, current_size_gb, current_quality,
                     found_size_gb, found_quality, quality_downgrade, status,
                     release_guid, download_url, mode, indexer, seeders, release_title, tmdb_rating, run_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, 'manual', ?, ?, ?, ?, ?)
                """, (
                    movie_id, movie_title, movie.get("year"), size_gb, str(current_quality),
                    found_size_gb, str(found_quality), 1 if is_downgrade else 0,
                    proper_guid, best_candidate.get("download_url"),
                    release.get("indexer"), best_candidate.get("peers", 0), release.get("title"), tmdb_rating,
                    run_id_from_db
                ))
                conn.commit()

                summary["pending_approval"] += 1
                continue

            # Quality match mode - auto queue if quality matches
            # Quality match mode - auto queue if quality matches
            if rules["trigger_logic"] == "quality_match" and should_proceed:
                try:
                    proper_guid = extract_proper_guid(best_candidate.get("release", {}))
                    download_url = best_candidate.get("download_url", "")
                    original_guid = best_candidate.get("release", {}).get("guid", "")
                    release = best_candidate.get("release", {})
                    release_title = release.get("title", f"{movie_title} 2025")

                    if original_guid.startswith("http"):
                        torrent_id = None
                        match = re.search(r'torrentid=(\d+)', original_guid)
                        if match:
                            torrent_id = match.group(1)
                            proper_guid = f"Prowlarr:{torrent_id}"
                        else:
                            match = re.search(r'/(\d+)(?:/|$)', original_guid)
                            if match:
                                torrent_id = match.group(1)
                                proper_guid = f"Prowlarr:{torrent_id}"

                    logger.info(f"Deleting existing file for '{movie_title}' before replacement")
                    await client.delete_movie_file_only(movie_id)

                    await client.download_release_by_guid(
                        movie_id=movie_id,
                        guid=proper_guid,
                        indexerId=1,
                        download_url=download_url,
                        title=release_title,
                        publish_date=datetime.utcnow().isoformat()
                    )
        
                    summary["replacements_queued"] += 1

                    # Insert into pending_replacements for poller tracking
                    conn.execute("""
                        INSERT INTO pending_replacements
                        (movie_id, movie_title, movie_year, current_size_gb, current_quality,
                         found_size_gb, found_quality, quality_downgrade, status,
                         release_guid, download_url, mode, indexer, seeders, release_title, tmdb_rating, run_id)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, 'quality_match', ?, ?, ?, ?, ?)
                    """, (
                        movie_id, movie_title, movie.get("year"), size_gb, str(current_quality),
                        found_size_gb, str(found_quality), 1 if is_downgrade else 0,
                        proper_guid, download_url,
                        release.get("indexer"), best_candidate.get("peers", 0), release_title,
                        movie.get("ratings", {}).get("tmdb", {}).get("value") or movie.get("tmdbRating"),
                        run_id_from_db
                    ))
                    conn.commit()

                    # Add to completed jobs
                    await add_completed_job(
                        movie_id=movie_id,
                        movie_title=movie_title,
                        movie_year=movie.get("year", 0),
                        current_size_gb=size_gb,
                        current_quality=current_quality,
                        found_size_gb=found_size_gb,
                        found_quality=found_quality,
                        mode="quality_match",
                        status="queued",
                        indexer=release.get("indexer"),
                        seeders=best_candidate.get("peers", 0),
                        tmdb_rating=movie.get("ratings", {}).get("tmdb", {}).get("value") or movie.get("tmdbRating"),
                        run_id=run_id_from_db,
                        conn=conn
                    )

                    logger.info(f"[QUALITY MATCH MODE] Queued release for {movie_title}: {found_size_gb:.2f}GB, Quality: {found_quality}")
                except Exception as e:
                    logger.error(f"Failed to queue release for {movie_title}: {e}")
                    summary["replacements_failed"] += 1
                continue

            # Auto mode
            if rules["trigger_logic"] == "auto":
                proper_guid = extract_proper_guid(best_candidate.get("release", {}))
                download_url = best_candidate.get("download_url", "")
                release = best_candidate.get("release", {})
                release_title = release.get("title", f"{movie_title} 2025")

                logger.info(f"Deleting existing file for '{movie_title}' before replacement")
                await client.delete_movie_file_only(movie_id)

                await client.download_release_by_guid(
                    movie_id=movie_id,
                    guid=proper_guid,
                    indexerId=1,
                    download_url=download_url,
                    title=release_title,
                    publish_date=datetime.utcnow().isoformat()
                )
                summary["replacements_queued"] += 1
    
                # Insert into pending_replacements for poller tracking
                conn.execute("""
                    INSERT INTO pending_replacements
                    (movie_id, movie_title, movie_year, current_size_gb, current_quality,
                    found_size_gb, found_quality, quality_downgrade, status,
                    release_guid, download_url, mode, indexer, seeders, release_title, tmdb_rating, run_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, 'auto', ?, ?, ?, ?, ?)
                """, (
                    movie_id, movie_title, movie.get("year"), size_gb, str(current_quality),
                    found_size_gb, str(found_quality), 1 if is_downgrade else 0,
                    proper_guid, download_url,
                    release.get("indexer"), best_candidate.get("peers", 0), release_title,
                    movie.get("ratings", {}).get("tmdb", {}).get("value") or movie.get("tmdbRating"),
                    run_id_from_db
                ))
                conn.commit()
    
                # Add to completed jobs
                await add_completed_job(
                    movie_id=movie_id,
                    movie_title=movie_title,
                    movie_year=movie.get("year", 0),
                    current_size_gb=size_gb,
                    current_quality=current_quality,
                    found_size_gb=found_size_gb,
                    found_quality=found_quality,
                    mode="auto",
                    status="queued",
                    indexer=release.get("indexer"),
                    seeders=best_candidate.get("peers", 0),
                    tmdb_rating=movie.get("ratings", {}).get("tmdb", {}).get("value") or movie.get("tmdbRating"),
                    run_id=run_id_from_db,
                    conn=conn
                )
    
                logger.info(f"[AUTO MODE] Queued release for {movie_title}: {found_size_gb:.2f} GB")

            # NOTE: last_processed_movie_id is now saved in the batch update above
            # No need for separate update here

            # Configurable delay between movies
            await asyncio.sleep(delay_seconds)
            logger.debug(f"Applied {delay_seconds}s delay before next movie")

        # Dry-run CSV
        if dry_run and csv_rows:
            output = io.StringIO()
            fieldnames = ['Movie', 'Year', 'Current Size (GB)', 'Current Quality', 
                         'Found Size (GB)', 'Found Quality', 'Outcome', 
                         'Quality Decision', 'Is Downgrade', 'Mode']
            writer = csv.DictWriter(output, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(csv_rows)
            summary["csv_data"] = output.getvalue()
        elif dry_run and not csv_rows:
            output = io.StringIO()
            fieldnames = ['Movie', 'Year', 'Current Size (GB)', 'Current Quality', 
                         'Found Size (GB)', 'Found Quality', 'Outcome', 
                         'Quality Decision', 'Is Downgrade', 'Mode']
            writer = csv.DictWriter(output, fieldnames=fieldnames)
            writer.writeheader()
            summary["csv_data"] = output.getvalue()
            logger.info("Created header-only CSV for dry run (no movies to report)")

         # ========== UPDATE run history with final stats ==========
        completed_at = datetime.utcnow()
        summary["completed_at"] = completed_at.isoformat()
        
        conn.execute("""
                    UPDATE run_history 
                    SET completed_at = ?,
                        total_movies_processed = ?,
                        candidates_found = ?,
                        replacements_queued = ?,
                        replacements_failed = ?,
                        quality_skipped = ?,
                        no_releases_found = ?,
                        pending_approval = ?,
                        csv_data = ?
                    WHERE id = ?
                """, (
                    completed_at,
                    summary["total_movies_processed"],
                    summary["candidates_found"],
                    summary["replacements_queued"],
                    summary["replacements_failed"],
                    summary["quality_skipped"],
                    summary["no_releases_found"],
                    summary["pending_approval"],
                    summary.get("csv_data"),
                    run_id_from_db
                ))
        # ========== END RUN HISTORY UPDATE ==========

        # ========== SAVE TRACKING DETAILS FOR ALL RUNS (dry and real) ==========
        # Save quality skipped movies
        for movie in quality_skipped_movies:
            conn.execute("""
                INSERT INTO run_details
                (run_id, movie_title, movie_year, category, current_size_gb, current_quality,
                 found_size_gb, found_quality, skip_reason, tmdb_rating)
                VALUES (?, ?, ?, 'quality_skipped', ?, ?, ?, ?, ?, ?)
            """, (
                run_id_from_db,
                movie['title'],
                movie.get('year'),
                movie['current_size_gb'],
                movie['current_quality'],
                movie.get('found_size_gb'),
                movie.get('found_quality'),
                movie['skip_reason'],
                movie.get('tmdb_rating')  # ← ADD THIS
            ))

        # Save no releases movies
        for movie in no_releases_movies:
            conn.execute("""
                INSERT INTO run_details
                (run_id, movie_title, movie_year, category, current_size_gb, current_quality, tmdb_rating)
                VALUES (?, ?, ?, 'no_releases', ?, ?, ?)
            """, (
                run_id_from_db,
                movie['title'],
                movie.get('year'),
                movie['current_size_gb'],
                movie['current_quality'],
                movie.get('tmdb_rating')  # ← ADD THIS
            ))

        # Save processed movies (optional - can be large, maybe limit to 500)
        for movie in processed_movies[:500]:  # Limit to 500 to avoid huge inserts
            conn.execute("""
                INSERT INTO run_details
                (run_id, movie_title, movie_year, category, current_size_gb, current_quality, date_added, tmdb_rating)
                VALUES (?, ?, ?, 'processed', ?, ?, ?, ?)
            """, (
                run_id_from_db,
                movie['title'],
                movie.get('year'),
                movie['current_size_gb'],
                movie['current_quality'],
                movie.get('date_added'),
                movie.get('tmdb_rating')
            ))

        logger.info(f"Saved {len(quality_skipped_movies)} quality_skipped, {len(no_releases_movies)} no_releases, {len(processed_movies[:500])} processed movies to run_details")
        # ========== END TRACKING SAVE ==========
        conn.commit()

        # Only clear run_state if we've processed ALL candidates in the snapshot
        if candidate_snapshot and start_index >= len(candidate_snapshot):
            conn.execute("DELETE FROM run_state WHERE id = 1")
            conn.commit()
            logger.info("Completed full cycle, cleared run_state")

        logger.info(f"Run complete: {summary['total_movies_processed']} processed, "
                    f"{summary['replacements_queued']} queued, "
                    f"{summary['pending_approval']} pending")

    except Exception as e:
        logger.error(f"Unexpected error during run: {e}")
        summary["error"] = str(e)
    finally:
        if run_id:
            _active_run["completed"] = not _active_run.get("cancelled", False)
            _active_run["is_running"] = False
        conn.close()

    return summary