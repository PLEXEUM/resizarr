from typing import Optional

from app.core.radarr_client import RadarrClient
from app.utils.logger import get_logger

logger = get_logger()

SEARCH_TIMEOUT = 300


class SonarrClient(RadarrClient):
    """Sonarr's API works the same as Radarr's for requests, commands, grabs and custom formats."""
    app_name = "Sonarr"

    async def test_connection(self, url: str, api_key: str) -> tuple[bool, str]:
        """Test connection to a Sonarr instance."""
        try:
            status = await SonarrClient(url, api_key)._request("GET", "system/status")
        except Exception as e:
            return False, f"Connection failed: {e}"
        if status.get("appName", "Sonarr") != "Sonarr":
            return False, f"This is {status['appName']}, not Sonarr"
        return True, "Connection successful"

    async def get_series(self) -> list:
        return await self._request("GET", "series")

    async def get_episodes(self, series_id: int, season_number: int) -> list:
        return await self._request("GET", "episode", params={"seriesId": series_id, "seasonNumber": season_number})

    async def get_season_files(self, series_id: int, season_number: int) -> list:
        files = await self._request("GET", "episodefile", params={"seriesId": series_id})
        return [f for f in files if f.get("seasonNumber") == season_number]

    async def search_season(self, series_id: int, season_number: int) -> list:
        """Search all indexers for a season.

        Not retried after a timeout, because Sonarr is still busy with the first search and would start another.
        """
        try:
            return await self._request("GET", "release", timeout=SEARCH_TIMEOUT, attempts=1,
                                       params={"seriesId": series_id, "seasonNumber": season_number})
        except ConnectionError:
            raise ConnectionError(f"Sonarr's search failed or took longer than {SEARCH_TIMEOUT // 60} minutes")

    async def get_grab_history(self, series_id: int, season_number: Optional[int] = None) -> list:
        """Get the grabs Sonarr has recorded for a season."""
        return await self._request("GET", "history/series", params={
            "seriesId": series_id, "seasonNumber": season_number, "eventType": "grabbed"})

    async def get_queue_items(self, series_id: Optional[int] = None) -> list:
        """Get the active downloads for a series or for all series, one item per episode."""
        return await self._request("GET", "queue/details", params={"seriesId": series_id} if series_id else {})

    async def manual_import(self, files: list, series_id: int, download_id: str) -> int:
        """Import episode files, replacing the current ones. Returns the command ID."""
        command = await self._request("POST", "command", json={
            "name": "ManualImport",
            "importMode": "auto",
            "files": [{
                "path": f["path"],
                "folderName": f.get("folderName"),
                "seriesId": series_id,
                "episodeIds": [e["id"] for e in f["episodes"]],
                "quality": f["quality"],
                "languages": f["languages"],
                "releaseGroup": f.get("releaseGroup"),
                "indexerFlags": f.get("indexerFlags", 0),
                "releaseType": f.get("releaseType"),
                "downloadId": download_id
            } for f in files]
        })
        return command["id"]
