import asyncio
from datetime import datetime
from app.utils.logger import get_logger
from app.db.database import get_connection
from app.core.clients import APPS, get_client
from app.core.replacer import advance_replacement
from app.core.season_replacer import advance_season_replacement

logger = get_logger()

# Track if poller is running
_poller_in_progress = False


async def poll_pending_replacements():
    """Check all queued replacements and import the ones that have finished downloading."""
    global _poller_in_progress

    if _poller_in_progress:
        logger.warning("Poller already running, skipping this interval")
        return

    _poller_in_progress = True
    conn = get_connection()

    try:
        config = conn.execute("SELECT * FROM config WHERE id = 1").fetchone()
        clients = {app: client for app in APPS if (client := get_client(config, app))}
        if not clients:
            logger.warning("Radarr and Sonarr are not configured, skipping poll")
            return

        queued = conn.execute("SELECT * FROM pending_replacements WHERE status = 'queued'").fetchall()
        logger.info(f"Polling {len(queued)} queued replacements" if queued else "No queued replacements to poll")
        for record in queued:
            if record["app"] in clients:
                await check_record_status(clients[record["app"]], conn, dict(record))

        # Purge old run history (keep last 100)
        conn.execute("""
            DELETE FROM run_history
            WHERE id NOT IN (
                SELECT id FROM run_history
                ORDER BY started_at DESC
                LIMIT 100
            )
        """)
        conn.commit()

    except Exception as e:
        logger.error(f"Poller error: {e}")
    finally:
        conn.close()
        _poller_in_progress = False


async def check_record_status(client, conn, record: dict):
    """Move one queued replacement forward and save the result."""
    title = record["movie_title"]
    try:
        advance = advance_season_replacement if record["app"] == "sonarr" else advance_replacement
        result = await advance(client, record)
    except Exception as e:
        # Radarr or Sonarr may just be unreachable, so keep the replacement queued and try again next time
        logger.error(f"Poll failed for '{title}': {e}")
        conn.execute("UPDATE pending_replacements SET error_message = ? WHERE id = ?", (str(e)[:200], record["id"]))
        conn.commit()
        return

    state = result["state"]
    message = result.get("message")

    if state == "completed":
        finish_record(conn, record, result["size"] / (1024 ** 3), result["quality"])
    elif state == "failed":
        logger.error(f"Replacement failed for '{title}': {message}")
        now = datetime.utcnow()
        conn.execute("""
            UPDATE pending_replacements
            SET status = 'failed', completed_at = ?, error_message = ?
            WHERE id = ?
        """, (now, message, record["id"]))
        conn.execute("""
            UPDATE completed_jobs SET status = 'failed', completed_at = ?
            WHERE app = ? AND movie_id = ? AND season_number IS ? AND status = 'queued'
        """, (now, record["app"], record["movie_id"], record["season_number"]))
    else:
        if state == "importing":
            logger.info(f"Download finished for '{title}', {client.app_name} is importing it")
        fail_count = record["fail_count"] or 0
        if result.get("problem"):
            fail_count += 1
        elif state == "waiting":
            fail_count = 0
        conn.execute("""
            UPDATE pending_replacements
            SET fail_count = ?, error_message = ?, import_command_id = ?
            WHERE id = ?
        """, (fail_count, message, result.get("import_command_id") or record["import_command_id"], record["id"]))
    conn.commit()


def finish_record(conn, record: dict, new_size_gb: float, new_quality: str):
    """Mark a replacement as completed and add it to the space saved."""
    space_saved = record["current_size_gb"] - new_size_gb
    now = datetime.utcnow()

    logger.info(f"✅ Replacement completed for '{record['movie_title']}': "
                f"{record['current_size_gb']:.2f}GB → {new_size_gb:.2f}GB ({new_quality})")
    conn.execute("""
        UPDATE pending_replacements
        SET status = 'completed', completed_at = ?, found_size_gb = ?, found_quality = ?, error_message = NULL
        WHERE id = ?
    """, (now, new_size_gb, new_quality, record["id"]))
    conn.execute("""
        UPDATE completed_jobs
        SET status = 'completed', completed_at = ?, found_size_gb = ?, found_quality = ?
        WHERE app = ? AND movie_id = ? AND season_number IS ? AND status = 'queued'
    """, (now, new_size_gb, new_quality, record["app"], record["movie_id"], record["season_number"]))
    if space_saved > 0:
        conn.execute("UPDATE stats SET total_space_saved_gb = total_space_saved_gb + ? WHERE id = 1", (space_saved,))


async def start_poller(interval_minutes: int = 5):
    """Run the poller on a loop at the given interval."""
    logger.info(f"Poller started with {interval_minutes} minute interval")
    while True:
        await poll_pending_replacements()
        await asyncio.sleep(interval_minutes * 60)