"""Run with: python -m unittest discover tests"""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

from app.core.season_replacer import advance_season_replacement, select_episode_files, start_season_replacement
from app.core.replacer import ReplacementError
from app.core.season_scanner import find_oversized_seasons, next_batch, pick_season_pack, run_season_scan
from app.core.sonarr_client import SonarrClient
from app.db.database import get_connection, init_db

GB = 1024 ** 3
NOT_UPGRADE = {"reason": "Not an upgrade for existing episode file(s). Existing quality: Bluray-1080p."}
RULES = {"current_operator": ">", "current_size": 3, "current_unit": "GB", "target_operator": "<", "target_size": 2,
         "target_unit": "GB", "min_size": 300, "min_size_unit": "MB", "quality_rule": "any",
         "min_quality_threshold": None, "min_peers": 2, "language": "English", "folder_pattern": None}
SEASON = {"id": 7, "season": 1, "episodes": 2, "size_gb": 10}
EPISODES = [{"id": 1, "episodeFileId": 11}, {"id": 2, "episodeFileId": 12}]
SIZES = {11: 5 * GB, 12: 5 * GB}


def pack(**changes):
    return {"title": "Show.S01.1080p", "guid": "g", "indexerId": 1, "size": 3 * GB, "fullSeason": True,
            "mappedSeriesId": 7, "mappedSeasonNumber": 1, "mappedEpisodeNumbers": [1, 2], "seeders": 9, "leechers": 0,
            "languages": [{"name": "English"}], "quality": {"quality": {"name": "WEBDL-1080p", "source": "web"}},
            "rejections": ["Existing file meets cutoff"], **changes}


def downloaded(*episode_ids, **changes):
    return {"path": f"/d/{episode_ids}.mkv", "size": GB, "series": {"id": 7}, "seasonNumber": 1,
            "episodes": [{"id": i} for i in episode_ids], "quality": {}, "languages": [],
            "rejections": [NOT_UPGRADE], **changes}


def pick(releases, **rules):
    return pick_season_pack(releases, SEASON, "Bluray-1080p", {**RULES, **rules},
                            {"title_patterns": [], "source_types": []}, lambda r: r["quality"]["quality"]["name"])


class FindSeasonsTest(unittest.TestCase):
    def seasons(self, **changes):
        stats = {"episodeFileCount": 10, "totalEpisodeCount": 10, "sizeOnDisk": 50 * GB, **changes}
        return find_oversized_seasons([{"id": 7, "title": "Show", "path": "/tv/Show", "seasons": [
            {"seasonNumber": 0, "statistics": stats}, {"seasonNumber": 1, "statistics": stats}]}], RULES)

    def test_uses_size_per_episode_and_skips_specials(self):
        self.assertEqual([s["title"] for s in self.seasons()], ["Show - Season 01"])
        self.assertEqual(self.seasons(sizeOnDisk=20 * GB), [])

    def test_skips_incomplete_and_airing_seasons(self):
        self.assertEqual(self.seasons(totalEpisodeCount=12), [])

    def test_skips_anime(self):
        stats = {"episodeFileCount": 10, "totalEpisodeCount": 10, "sizeOnDisk": 50 * GB}
        series = {"id": 7, "title": "Show", "seasons": [{"seasonNumber": 1, "statistics": stats}]}
        self.assertEqual(len(find_oversized_seasons([{**series, "seriesType": "standard"}], RULES)), 1)
        self.assertEqual(find_oversized_seasons([{**series, "seriesType": "anime"}], RULES), [])

    def test_batches_continue_and_start_over(self):
        seasons = [{"key": k} for k in "abc"]
        batch, checked = next_batch(seasons, [], 2)
        self.assertEqual([s["key"] for s in batch], ["a", "b"])
        batch, checked = next_batch(seasons, checked, 2)
        self.assertEqual([s["key"] for s in batch], ["c"])
        self.assertEqual([s["key"] for s in next_batch(seasons, checked, 2)[0]], ["a", "b"])


class PickSeasonPackTest(unittest.TestCase):
    def test_picks_smallest_pack_that_passes(self):
        small, tiny, big = pack(size=2 * GB), pack(size=GB // 10), pack(size=9 * GB)
        self.assertIs(pick([big, pack(), small, tiny])[0]["release"], small)

    def test_ignores_releases_that_are_not_this_exact_season(self):
        for change in ({"fullSeason": False}, {"mappedSeriesId": 8}, {"mappedSeasonNumber": 2},
                       {"mappedEpisodeNumbers": [1]}, {"rejections": ["Multi-season releases are not supported"]}):
            self.assertEqual(pick([pack(**change)]), (None, "No season packs found"), change)

    def test_applies_rules(self):
        self.assertIn("peers", pick([pack(seeders=1)])[1])
        self.assertIn("language", pick([pack(languages=[{"name": "French"}])])[1])
        self.assertIn("quality", pick([pack()], quality_rule="equal_or_better")[1])
        self.assertIn("size", pick([pack(size=9 * GB)])[1])


class SelectEpisodeFilesTest(unittest.TestCase):
    def select(self, files, episodes=EPISODES, sizes=SIZES):
        return select_episode_files(files, 7, 1, episodes, sizes)

    def test_selects_all_episodes(self):
        self.assertEqual(len(self.select([downloaded(1), downloaded(2)])[0]), 2)

    def test_skips_samples_wrong_series_and_larger_files(self):
        for change in ({"rejections": [{"reason": "Sample"}]}, {"series": {"id": 8}}, {"seasonNumber": 2},
                       {"size": 5 * GB}):
            files, problem = self.select([downloaded(1, **change)])
            self.assertEqual(files, [], change)
            self.assertTrue(problem)

    def test_keeps_files_added_after_approval(self):
        self.assertEqual(self.select([downloaded(1)], sizes={12: 5 * GB})[0], [])

    def test_only_replaces_double_episode_when_both_are_downloaded(self):
        double = [{"id": 1, "episodeFileId": 11}, {"id": 2, "episodeFileId": 11}]
        self.assertEqual(self.select([downloaded(1)], double, {11: 5 * GB})[0], [])
        self.assertEqual(len(self.select([downloaded(1), downloaded(2)], double, {11: 5 * GB})[0]), 2)


class FakeSonarr:
    def __init__(self, files=(11, 12), queue=(), downloads=(), command="completed"):
        self.files = [{"id": i, "size": 5 * GB if i < 20 else GB, "seasonNumber": 1} for i in files]
        self.queue, self.downloads, self.command, self.grabs, self.imports = queue, downloads, command, [], []

    async def get_season_files(self, series_id, season): return self.files
    async def get_episodes(self, series_id, season): return EPISODES
    async def get_queue_items(self, series_id): return self.queue
    async def get_command_status(self, command_id): return self.command
    async def get_manual_import(self, download_id): return self.downloads
    async def get_grab_history(self, series_id, season): return [{"id": len(self.grabs), "downloadId": "D"}]
    async def grab_release(self, guid, indexer_id): self.grabs.append(guid)

    async def manual_import(self, files, series_id, download_id):
        self.imports.append(len(files))
        return 5


def record(**changes):
    return {"movie_id": 7, "season_number": 1, "release_guid": "g", "indexer_id": 1, "release_title": "Show.S01.1080p",
            "found_size_gb": 3, "episode_file_ids": json.dumps([11, 12]), "download_id": "D",
            "import_command_id": None, "fail_count": 0, **changes}


REFUSED = [{"downloadId": "D", "trackedDownloadState": "importPending", "trackedDownloadStatus": "warning"}] * 2


class SearchSeasonTest(unittest.IsolatedAsyncioTestCase):
    async def test_slow_search_is_not_repeated(self):
        with patch("httpx.AsyncClient.request", side_effect=httpx.ReadTimeout("")) as request:
            with self.assertRaisesRegex(ConnectionError, "took longer than 5 minutes"):
                await SonarrClient("http://sonarr", "key").search_season(7, 1)
        self.assertEqual(request.call_count, 1)


class RunSeasonScanTest(unittest.IsolatedAsyncioTestCase):
    async def test_failed_season_is_checked_again_in_the_next_scan(self):
        stats = {"episodeFileCount": 2, "totalEpisodeCount": 2, "sizeOnDisk": 10 * GB}
        client = SonarrClient("http://sonarr", "key")
        client.get_custom_formats = AsyncMock(return_value=[])
        client.get_series = AsyncMock(return_value=[
            {"id": i, "title": f"Show {i}", "seasons": [{"seasonNumber": 1, "statistics": stats}]} for i in (1, 2)])
        client.get_season_files = AsyncMock(return_value=[])
        client.get_queue_items = AsyncMock(return_value=[])
        client.search_season = AsyncMock(side_effect=[ConnectionError("too slow"), []])

        with tempfile.TemporaryDirectory() as folder, \
                patch("app.db.database.DB_PATH", Path(folder) / "test.db"), \
                patch("app.core.season_scanner.get_client", return_value=client):
            init_db()
            conn = get_connection()
            conn.execute("INSERT INTO rules (id, current_operator, current_size, current_unit, target_operator, "
                         "target_size, target_unit, quality_rule, trigger_logic, operation_delay_seconds) "
                         "VALUES (2, '>', 3, 'GB', '<', 2, 'GB', 'any', 'manual', 0)")
            conn.commit()
            summary = await run_season_scan(batch_limit=5)
            checked = json.loads(conn.execute("SELECT candidate_snapshot FROM run_state WHERE id = 2").fetchone()[0])
            reasons = [r[0] for r in conn.execute(
                "SELECT skip_reason FROM run_details WHERE category = 'quality_skipped'")]
            conn.close()

        self.assertNotIn("error", summary)
        self.assertEqual(checked, ["2:1"])
        self.assertEqual(reasons, ["❌ too slow"])


class SeasonReplacementTest(unittest.IsolatedAsyncioTestCase):
    async def test_start(self):
        client = FakeSonarr()
        started = await start_season_replacement(client, record())
        self.assertEqual((client.grabs, started["download_id"], json.loads(started["episode_file_ids"])),
                         (["g"], "D", [11, 12]))

    async def test_start_refuses_when_already_smaller(self):
        with self.assertRaises(ReplacementError):
            await start_season_replacement(FakeSonarr(files=(21, 22)), record())

    async def test_imports_whole_pack_after_download(self):
        client = FakeSonarr(queue=REFUSED, downloads=[downloaded(1), downloaded(2)])
        result = await advance_season_replacement(client, record())
        self.assertEqual((result["state"], client.imports), ("importing", [2]))

    async def test_completed_when_all_files_are_replaced(self):
        result = await advance_season_replacement(FakeSonarr(files=(21, 22)), record())
        self.assertEqual((result["state"], result["size"]), ("completed", 2 * GB))

    async def test_not_completed_while_import_is_running(self):
        importing = [{"downloadId": "D", "trackedDownloadState": "importing", "trackedDownloadStatus": "ok"}]
        for client, changes in ((FakeSonarr(files=(21,), command="started"), {"import_command_id": 5}),
                                (FakeSonarr(files=(21,), queue=importing), {})):
            self.assertEqual((await advance_season_replacement(client, record(**changes)))["state"], "importing")

    async def test_removed_download_keeps_files(self):
        result = await advance_season_replacement(FakeSonarr(), record(fail_count=2))
        self.assertEqual(result["state"], "failed")
        self.assertIn("were kept", result["message"])

    async def test_partly_replaced_season_is_completed_with_real_size(self):
        result = await advance_season_replacement(FakeSonarr(files=(21, 12)), record(fail_count=2))
        self.assertEqual((result["state"], result["size"]), ("completed", 6 * GB))


if __name__ == "__main__":
    unittest.main()
