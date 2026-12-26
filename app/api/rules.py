from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Literal, Optional
import json
from app.core.clients import RULES_ID, get_client
from app.db.database import get_connection
from app.utils.validators import validate_size_value
from app.utils.logger import get_logger

router = APIRouter()
logger = get_logger()


class RulesInput(BaseModel):
    current_operator: str
    current_size: float
    current_unit: str
    target_operator: str
    target_size: float
    target_unit: str
    min_size: Optional[float] = 100
    min_size_unit: Optional[str] = "MB"
    excluded_extensions: Optional[list] = []
    quality_rule: str = "equal_or_better"
    min_quality_threshold: Optional[str] = None  # ADD THIS NEW FIELD
    trigger_logic: str = "manual"
    min_peers: Optional[int] = 2
    language: Optional[str] = "English"
    # NEW FIELDS
    operation_delay_seconds: Optional[int] = 3
    folder_pattern: Optional[str] = None


@router.get("/rules")
async def get_rules(app: Literal["radarr", "sonarr"] = "radarr"):
    """Get current replacement rules. For Sonarr, all sizes are per episode."""
    conn = get_connection()
    rules = conn.execute("SELECT * FROM rules WHERE id = ?", (RULES_ID[app],)).fetchone()
    conn.close()

    if not rules:
        return {"configured": False}

    return {
        "configured": True,
        "current_operator": rules["current_operator"],
        "current_size": rules["current_size"],
        "current_unit": rules["current_unit"],
        "target_operator": rules["target_operator"],
        "target_size": rules["target_size"],
        "target_unit": rules["target_unit"],
        "min_size": rules["min_size"],
        "min_size_unit": rules["min_size_unit"],
        "excluded_extensions": json.loads(rules["excluded_extensions"] or "[]"),
        "quality_rule": rules["quality_rule"],
        "min_quality_threshold": rules["min_quality_threshold"],  # Changed
        "trigger_logic": rules["trigger_logic"],
        "min_peers": rules["min_peers"] if rules["min_peers"] is not None else 0,
        "language": rules["language"] if rules["language"] is not None else "Any",
        "operation_delay_seconds": rules["operation_delay_seconds"] or 3,
        "folder_pattern": rules["folder_pattern"] or ""
    }


@router.get("/quality-types")
async def get_quality_types(app: Literal["radarr", "sonarr"] = "radarr"):
    """Get unique quality types from existing movie files, ordered by quality (best to worst)."""
    from app.utils.quality_ranking import get_quality_score
    
    conn = get_connection()
    config = conn.execute("SELECT * FROM config WHERE id = 1").fetchone()
    conn.close()
    
    client = get_client(config, app)
    if not client:
        return {"quality_types": []}
    
    try:
        # Sonarr has no single call for all episode files, so only offer the common qualities
        movies = await client.get_movies() if app == "radarr" else []
        
        quality_types = set()
        for movie in movies:
            movie_file = movie.get("movieFile")
            if movie_file:
                file_quality_wrapper = movie_file.get("quality", {})
                if isinstance(file_quality_wrapper, dict):
                    file_quality_obj = file_quality_wrapper.get("quality", {})
                    if isinstance(file_quality_obj, dict):
                        quality_name = file_quality_obj.get("name")
                        if quality_name:
                            quality_types.add(quality_name)
        
        # Add common quality types as fallbacks
        common_qualities = [
            "WEBDL-1080p", "WEBDL-720p", "WEBDL-480p",
            "BluRay-1080p", "BluRay-720p", "BluRay-480p",
            "WEBRip-1080p", "WEBRip-720p", "WEBRip-480p",
            "HDTV-1080p", "HDTV-720p", "HDTV-480p",
            "DVD", "SDTV"
        ]
        for q in common_qualities:
            quality_types.add(q)
        
        # Sort by quality score DESCENDING (best first)
        quality_list = list(quality_types)
        quality_list.sort(key=lambda q: get_quality_score(q), reverse=True)
        
        return {"quality_types": quality_list}
        
    except Exception as e:
        logger.error(f"Failed to fetch quality types: {e}")
        return {"quality_types": []}

@router.post("/rules")
async def save_rules(data: RulesInput, app: Literal["radarr", "sonarr"] = "radarr"):
    """Save replacement rules."""
    # Validate operators
    if data.current_operator not in (">", "<"):
        raise HTTPException(status_code=400, detail="Invalid current operator")
    if data.target_operator not in (">", "<"):
        raise HTTPException(status_code=400, detail="Invalid target operator")
    
    # Validate units
    if data.current_unit not in ("GB", "MB"):
        raise HTTPException(status_code=400, detail="Invalid current unit")
    if data.target_unit not in ("GB", "MB"):
        raise HTTPException(status_code=400, detail="Invalid target unit")
    
    # Validate quality rule
    if data.quality_rule not in ("equal_or_better", "any", "same_only"):
        raise HTTPException(status_code=400, detail="Invalid quality rule")
    
    # Validate trigger logic
    if data.trigger_logic not in ("auto", "manual", "quality_match"):
        raise HTTPException(status_code=400, detail="Invalid trigger logic")
    
    # Validate sizes
    is_valid, error = validate_size_value(data.current_size)
    if not is_valid:
        raise HTTPException(status_code=400, detail=f"Current size: {error}")
    is_valid, error = validate_size_value(data.target_size)
    if not is_valid:
        raise HTTPException(status_code=400, detail=f"Target size: {error}")
    
    # Validate peers
    if data.min_peers < 0 or data.min_peers > 100:
        raise HTTPException(status_code=400, detail="Min peers must be between 0 and 100")
    
    # Validate delay
    if data.operation_delay_seconds < 0 or data.operation_delay_seconds > 30:
        raise HTTPException(status_code=400, detail="Delay must be between 0 and 30 seconds")

    conn = get_connection()
    try:
        existing = conn.execute("SELECT id FROM rules WHERE id = ?", (RULES_ID[app],)).fetchone()
        
        if existing:
            conn.execute("""
                UPDATE rules SET
                    current_operator = ?,
                    current_size = ?,
                    current_unit = ?,
                    target_operator = ?,
                    target_size = ?,
                    target_unit = ?,
                    min_size = ?,
                    min_size_unit = ?,
                    excluded_extensions = ?,
                    quality_rule = ?,
                    min_quality_threshold = ?,
                    trigger_logic = ?,
                    min_peers = ?,
                    language = ?,
                    operation_delay_seconds = ?,
                    folder_pattern = ?
                WHERE id = ?
            """, (
                data.current_operator, data.current_size, data.current_unit,
                data.target_operator, data.target_size, data.target_unit,
                data.min_size, data.min_size_unit,
                json.dumps(data.excluded_extensions),
                data.quality_rule, data.min_quality_threshold,  # Changed
                data.trigger_logic, data.min_peers, data.language,
                data.operation_delay_seconds, data.folder_pattern, RULES_ID[app]
            ))
        else:
            conn.execute("""
                INSERT INTO rules
                (id, current_operator, current_size, current_unit,
                 target_operator, target_size, target_unit,
                 min_size, min_size_unit, excluded_extensions,
                 quality_rule, min_quality_threshold, trigger_logic,
                 min_peers, language, operation_delay_seconds, folder_pattern)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                RULES_ID[app],
                data.current_operator, data.current_size, data.current_unit,
                data.target_operator, data.target_size, data.target_unit,
                data.min_size, data.min_size_unit,
                json.dumps(data.excluded_extensions),
                data.quality_rule, data.min_quality_threshold,  # Changed
                data.trigger_logic, data.min_peers, data.language,
                data.operation_delay_seconds, data.folder_pattern
            ))
        
        conn.commit()
        logger.info("Rules saved successfully")
        return {"success": True, "message": "Rules saved"}
        
    except Exception as e:
        logger.error(f"Failed to save rules: {e}")
        raise HTTPException(status_code=500, detail="Failed to save rules")
    finally:
        conn.close()