"""Pick the right client for a replacement's app."""
from typing import Optional

from app.core.radarr_client import RadarrClient
from app.core.sonarr_client import SonarrClient

APPS = {"radarr": RadarrClient, "sonarr": SonarrClient}
RULES_ID = {"radarr": 1, "sonarr": 2}


def is_configured(config, app: str) -> bool:
    return bool(config and config[f"{app}_url"] and config[f"{app}_api_key"])


def get_client(config, app: str) -> Optional[RadarrClient]:
    """Return a client, or None if this app is not configured."""
    if not is_configured(config, app):
        return None
    return APPS[app](config[f"{app}_url"], config[f"{app}_api_key"])
