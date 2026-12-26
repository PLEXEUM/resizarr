from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional

from app.db.database import get_connection
from app.core.clients import get_client
from app.core.downloads import get_active_downloads
from app.core.replacer import ReplacementError, start_replacement
from app.core.season_replacer import start_season_replacement
from app.utils.logger import get_logger

router = APIRouter()
logger = get_logger()


class ApproveInput(BaseModel):
    override_quality: Optional[bool] = False


class BatchApproveInput(BaseModel):
    ids: list[int]
    override_quality: Optional[bool] = False


@router.get("/pending")
async def get_pending(page: int = 1, per_page: int = 20):
    """Get paginated pending replacements."""
    offset = (page - 1) * per_page

    conn = get_connection()

    total = conn.execute("""
        SELECT COUNT(*) FROM pending_replacements
        WHERE status = 'pending'
    """).fetchone()[0]

    records = conn.execute("""
        SELECT id, movie_title, movie_year, current_size_gb, current_quality,
           found_size_gb, found_quality, created_at, indexer, seeders, release_title, tmdb_rating, app, season_number
        FROM pending_replacements
        WHERE status = 'pending'
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
    """, (per_page, offset)).fetchall()

    conn.close()

    return {
        "total": total,
        "page": page,
        "per_page": per_page,
        "pages": (total + per_page - 1) // per_page,
        "records": [dict(r) for r in records]
    }


@router.post("/pending/{record_id}/approve")
async def approve_pending(record_id: int, data: ApproveInput):
    """Approve a single pending replacement."""
    conn = get_connection()
    record = conn.execute("""
        SELECT * FROM pending_replacements WHERE id = ?
    """, (record_id,)).fetchone()

    if record:
        record = dict(record)
    
    if not record:
        conn.close()
        raise HTTPException(status_code=404, detail="Record not found")
    
    if record["status"] != "pending":
        conn.close()
        raise HTTPException(
            status_code=400,
            detail=f"Record is not pending (status: {record['status']})"
        )
    
    config = conn.execute("SELECT * FROM config WHERE id = 1").fetchone()
    client = get_client(config, record["app"])
    if not client:
        conn.close()
        raise HTTPException(status_code=400, detail=f"{record['app'].title()} not configured")

    try:
        await approve_record(conn, client, record)
        return {"success": True, "message": f"Approved: {record['movie_title']}"}
    except ReplacementError as e:
        raise HTTPException(status_code=502, detail=f"{e} Nothing was replaced.")
    finally:
        conn.close()


async def approve_record(conn, client, record: dict, mode: str = "manual"):
    """Start the replacement for a pending record. The poller finishes it once the download is done."""
    title = record["movie_title"]
    if record["quality_downgrade"]:
        logger.info(f"Quality downgrade detected for '{title}', but proceeding anyway")

    # Claim the record first, so approving twice cannot start two downloads
    claimed = conn.execute("""
        UPDATE pending_replacements
        SET status = 'queued', queued_at = datetime('now'), fail_count = 0, error_message = NULL
        WHERE id = ? AND status = 'pending'
          AND NOT EXISTS (SELECT 1 FROM pending_replacements other
                          WHERE other.app = ? AND other.movie_id = ? AND other.season_number IS ?
                            AND other.status = 'queued')
    """, (record["id"], record["app"], record["movie_id"], record["season_number"])).rowcount
    conn.commit()
    if not claimed:
        raise ReplacementError(f"A replacement for '{title}' is already in progress.")

    try:
        start = start_season_replacement if record["app"] == "sonarr" else start_replacement
        started = await start(client, record)
    except Exception as e:
        logger.error(f"Could not start replacement for '{title}': {e}")
        conn.execute("""
            UPDATE pending_replacements
            SET status = 'pending', queued_at = NULL, error_message = ?
            WHERE id = ?
        """, (str(e)[:200], record["id"]))
        conn.commit()
        raise

    conn.execute("""
        UPDATE pending_replacements
        SET movie_file_id = ?, episode_file_ids = ?, download_id = ?, release_title = ?
        WHERE id = ?
    """, (started.get("movie_file_id"), started.get("episode_file_ids"), started["download_id"],
          started["release_title"], record["id"]))
    conn.commit()

    await add_completed_job(
        movie_id=record["movie_id"],
        movie_title=title,
        movie_year=record.get("movie_year", 0),
        current_size_gb=record["current_size_gb"],
        current_quality=record["current_quality"],
        found_size_gb=record["found_size_gb"],
        found_quality=record["found_quality"],
        mode=mode,
        status="queued",
        indexer=record.get("indexer"),
        seeders=record.get("seeders", 0),
        tmdb_rating=record.get("tmdb_rating"),
        run_id=record.get("run_id"),
        conn=conn,
        app=record["app"],
        season_number=record["season_number"]
    )
    logger.info(f"Approved '{title}'. The current file stays in place until the download has finished.")


@router.post("/pending/approve-batch")
async def approve_batch(data: BatchApproveInput):
    """Approve multiple pending replacements using the SAME logic as single approve."""
    if len(data.ids) > 50:
        raise HTTPException(status_code=400, detail="Maximum 50 approvals per batch")
    if not data.ids:
        raise HTTPException(status_code=400, detail="No IDs provided")

    conn = get_connection()
    config = conn.execute("SELECT * FROM config WHERE id = 1").fetchone()
    approved = []
    failed = []

    for record_id in data.ids:
        record = conn.execute("""
            SELECT * FROM pending_replacements WHERE id = ?
        """, (record_id,)).fetchone()

        if not record or record["status"] != "pending":
            failed.append(record_id)
            continue

        record = dict(record)

        client = get_client(config, record["app"])
        if not client:
            failed.append(record_id)
            continue

        try:
            await approve_record(conn, client, record)
            approved.append(record_id)
        except Exception as e:
            logger.error(f"Batch approve failed for {record_id}: {e}")
            failed.append(record_id)

    conn.close()

    return {
        "success": True,
        "approved": len(approved),
        "failed": len(failed),
        "approved_ids": approved,
        "failed_ids": failed
    }


@router.delete("/pending/clear-list")
async def clear_pending_list():
    """Clear all pending replacement records from the list."""
    conn = get_connection()
    
    result = conn.execute("SELECT COUNT(*) FROM pending_replacements WHERE status = 'pending'")
    count = result.fetchone()[0]
    
    conn.execute("DELETE FROM pending_replacements WHERE status = 'pending'")
    
    conn.commit()
    conn.close()
    
    logger.info(f"Cleared {count} pending records from list")
    return {"success": True, "count": count}


@router.delete("/pending/{record_id}")
async def delete_pending(record_id: int):
    """Delete/reject a pending replacement."""
    conn = get_connection()

    record = conn.execute("""
        SELECT * FROM pending_replacements WHERE id = ?
    """, (record_id,)).fetchone()

    if not record:
        conn.close()
        raise HTTPException(status_code=404, detail="Record not found")

    record = dict(record)

    # Add to completed jobs as rejected
    await add_completed_job(
        movie_id=record["movie_id"],
        movie_title=record["movie_title"],
        movie_year=record.get("movie_year", 0),
        current_size_gb=record["current_size_gb"],
        current_quality=record["current_quality"],
        found_size_gb=record["found_size_gb"],
        found_quality=record["found_quality"],
        mode="manual",
        status="rejected",
        indexer=record.get("indexer"),
        seeders=record.get("seeders", 0),
        tmdb_rating=record.get("tmdb_rating"),
        run_id=record.get("run_id"),
        app=record["app"],
        season_number=record["season_number"]
    )

    conn.execute(
        "DELETE FROM pending_replacements WHERE id = ?",
        (record_id,)
    )
    conn.commit()
    conn.close()

    logger.info(f"Deleted pending replacement: '{record['movie_title']}'")
    return {"success": True, "message": f"Deleted: {record['movie_title']}"}


@router.get("/downloads")
async def get_downloads():
    """Get the download progress of all queued replacements."""
    conn = get_connection()
    try:
        return await get_active_downloads(conn)
    finally:
        conn.close()


# ========== COMPLETED JOBS ENDPOINTS ==========
@router.get("/completed")
async def get_completed(page: int = 1, per_page: int = 20):
    """Get paginated completed jobs."""
    offset = (page - 1) * per_page
    
    conn = get_connection()
    
    total = conn.execute("SELECT COUNT(*) FROM completed_jobs").fetchone()[0]
    
    records = conn.execute("""
        SELECT * FROM completed_jobs
        ORDER BY completed_at DESC
        LIMIT ? OFFSET ?
    """, (per_page, offset)).fetchall()
    
    conn.close()
    
    return {
        "total": total,
        "page": page,
        "per_page": per_page,
        "pages": (total + per_page - 1) // per_page,
        "records": [dict(r) for r in records]
    }


@router.delete("/completed/clear")
async def clear_completed():
    """Clear all completed jobs."""
    conn = get_connection()
    result = conn.execute("SELECT COUNT(*) FROM completed_jobs")
    count = result.fetchone()[0]
    conn.execute("DELETE FROM completed_jobs")
    conn.commit()
    conn.close()
    logger.info(f"Cleared {count} completed job records")
    return {"success": True, "count": count}


async def add_completed_job(movie_id: int, movie_title: str, movie_year: int,
                            current_size_gb: float, current_quality: str,
                            found_size_gb: float, found_quality: str,
                            mode: str, status: str, indexer: str = None,
                            seeders: int = 0, tmdb_rating: float = None, run_id: int = None,
                            conn=None, app: str = "radarr", season_number: int = None):

    """Add a completed job record. If conn is provided, use it; otherwise open a new connection."""
    if conn is None:
        conn = get_connection()
        should_close = True
    else:
        should_close = False

    conn.execute("""
        INSERT INTO completed_jobs
        (movie_id, movie_title, movie_year, current_size_gb, current_quality,
         found_size_gb, found_quality, mode, status, completed_at, indexer, seeders, tmdb_rating, run_id,
         app, season_number)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'), ?, ?, ?, ?, ?, ?)
    """, (movie_id, movie_title, movie_year, current_size_gb, current_quality,
          found_size_gb, found_quality, mode, status, indexer, seeders, tmdb_rating, run_id,
          app, season_number))
    conn.commit()
    if should_close:
        conn.close()


@router.post("/completed/update-missing-details")
async def update_missing_completed_details():
    """Manually check status of queued jobs using the poller logic."""
    from app.core.poller import poll_pending_replacements
    
    try:
        logger.info("Manual status refresh triggered via Update Missing Details button")
        await poll_pending_replacements()
        return {
            "success": True,
            "message": "Status refresh completed - queued jobs updated"
        }
    except Exception as e:
        logger.error(f"Failed to refresh status: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to refresh status: {str(e)}")