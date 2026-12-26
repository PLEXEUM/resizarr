"""Run with: python -m unittest discover tests"""
import unittest

from app.core.radarr_client import ReleaseNotCachedError
from app.core.replacer import ReplacementError, advance_replacement, select_import_file, start_replacement

GB = 1024 ** 3
OLD = {"id": 10, "size": 20 * GB}
NEW = {"id": 11, "size": 3 * GB}
RELEASE = {"guid": "g1", "indexerId": 4, "indexer": "idx", "title": "Movie.2020.1080p"}
NOT_UPGRADE = {"reason": "Not an upgrade for existing movie file. Existing quality: Bluray-1080p."}


def record(**changes):
    return {"movie_id": 1, "current_size_gb": 20, "found_size_gb": 3, "release_guid": "g1", "indexer_id": 4,
            "indexer": "idx", "release_title": "Movie.2020.1080p", "movie_file_id": 10, "download_id": "ABC",
            "import_command_id": None, "fail_count": 0, **changes}


def import_file(**changes):
    return {"path": "/d/movie.mkv", "size": 3 * GB, "movie": {"id": 1}, "quality": {}, "languages": [],
            "rejections": [NOT_UPGRADE], **changes}


class FakeRadarr:
    def __init__(self, movie_file=OLD, queue=(), files=(), releases=(), grab_errors=(), command="completed"):
        self.movie_file, self.queue, self.files = movie_file, list(queue), list(files)
        self.releases, self.grab_errors, self.command = list(releases), list(grab_errors), command
        self.grabs, self.imports = [], []

    async def get_movie(self, movie_id):
        return {"id": movie_id, **({"movieFile": self.movie_file} if self.movie_file else {})}

    async def get_grab_history(self, movie_id):
        return [{"id": 5 + i, "downloadId": f"D{i}"} for i in range(len(self.grabs) + 1)]

    async def grab_release(self, guid, indexer_id):
        if self.grab_errors:
            raise self.grab_errors.pop(0)
        self.grabs.append((guid, indexer_id))

    async def search_for_releases(self, movie_id):
        return self.releases

    async def get_queue_items(self, movie_id):
        return self.queue

    async def get_command_status(self, command_id):
        return self.command

    async def get_manual_import(self, download_id):
        return self.files

    async def manual_import(self, file, movie_id, download_id):
        self.imports.append((file["path"], movie_id, download_id))
        return 99


def queue_item(state="importPending", status="warning"):
    return {"downloadId": "abc", "trackedDownloadState": state, "trackedDownloadStatus": status}


class StartReplacementTest(unittest.IsolatedAsyncioTestCase):
    async def test_grabs_release_and_remembers_download(self):
        client = FakeRadarr()
        started = await start_replacement(client, record())
        self.assertEqual(client.grabs, [("g1", 4)])
        self.assertEqual((started["movie_file_id"], started["download_id"]), (10, "D1"))

    async def test_searches_again_when_release_is_not_cached(self):
        client = FakeRadarr(grab_errors=[ReleaseNotCachedError()], releases=[{**RELEASE, "guid": "g2"}])
        await start_replacement(client, record())
        self.assertEqual(client.grabs, [("g2", 4)])

    async def test_fails_when_release_is_gone(self):
        client = FakeRadarr(grab_errors=[ReleaseNotCachedError()], releases=[{**RELEASE, "guid": "x", "title": "Other"}])
        with self.assertRaises(ReplacementError):
            await start_replacement(client, record())
        self.assertEqual(client.grabs, [])

    async def test_does_not_grab_release_of_another_movie(self):
        client = FakeRadarr(grab_errors=[ReleaseNotCachedError()], releases=[{**RELEASE, "mappedMovieId": 2}])
        with self.assertRaises(ReplacementError):
            await start_replacement(client, record())
        self.assertEqual(client.grabs, [])

    async def test_fails_when_radarr_refuses(self):
        with self.assertRaisesRegex(ReplacementError, "indexer failed"):
            await start_replacement(FakeRadarr(grab_errors=[ConnectionError("indexer failed")]), record())

    async def test_does_not_grab_when_current_file_is_already_smaller(self):
        client = FakeRadarr(movie_file={"id": 10, "size": 2 * GB})
        with self.assertRaises(ReplacementError):
            await start_replacement(client, record())
        self.assertEqual(client.grabs, [])


class AdvanceReplacementTest(unittest.IsolatedAsyncioTestCase):
    async def state(self, client, **changes):
        return await advance_replacement(client, record(**changes))

    async def test_waits_while_downloading(self):
        client = FakeRadarr(queue=[queue_item("downloading", "ok")])
        self.assertEqual((await self.state(client))["state"], "waiting")

    async def test_leaves_import_to_radarr_until_it_refuses(self):
        client = FakeRadarr(queue=[queue_item("importPending", "ok")], files=[import_file()])
        self.assertEqual((await self.state(client))["state"], "waiting")
        self.assertEqual(client.imports, [])

    async def test_imports_refused_download(self):
        client = FakeRadarr(queue=[queue_item()], files=[import_file()])
        result = await self.state(client)
        self.assertEqual((result["state"], result["import_command_id"]), ("importing", 99))
        self.assertEqual(client.imports, [("/d/movie.mkv", 1, "abc")])

    async def test_does_not_import_twice_while_import_is_running(self):
        client = FakeRadarr(queue=[queue_item()], files=[import_file()], command="started")
        self.assertEqual((await self.state(client, import_command_id=99))["state"], "importing")
        self.assertEqual(client.imports, [])

    async def test_gives_up_after_repeated_import_failures(self):
        client = FakeRadarr(queue=[queue_item()], files=[import_file()], command="failed")
        self.assertEqual((await self.state(client, import_command_id=99, fail_count=2))["state"], "failed")

    async def test_completed_when_file_changed(self):
        self.assertEqual((await self.state(FakeRadarr(movie_file=NEW)))["state"], "completed")

    async def test_removed_download_fails_after_a_few_polls(self):
        self.assertEqual((await self.state(FakeRadarr()))["state"], "waiting")
        result = await self.state(FakeRadarr(), fail_count=2)
        self.assertEqual(result["state"], "failed")
        self.assertIn("original file was kept", result["message"])

    async def test_record_from_version_that_deleted_first(self):
        old_style = dict(movie_file_id=None, download_id=None)
        waiting = FakeRadarr(movie_file=None, queue=[{**queue_item("downloading", "ok"), "title": RELEASE["title"]}])
        self.assertEqual((await self.state(waiting, **old_style))["state"], "waiting")
        self.assertEqual((await self.state(FakeRadarr(movie_file=NEW), **old_style))["state"], "completed")

    async def test_old_record_is_matched_when_torrent_name_differs(self):
        for title in ("Movie 2020 (1080p).mkv", "completely different name"):
            client = FakeRadarr(movie_file=None, queue=[{**queue_item("downloading", "ok"), "title": title}])
            result = await self.state(client, movie_file_id=None, download_id=None, fail_count=2)
            self.assertEqual(result["state"], "waiting", title)


class SelectImportFileTest(unittest.TestCase):
    def test_accepts_expected_rejections(self):
        chosen, problem = select_import_file([import_file()], 1, 20 * GB)
        self.assertIsNone(problem)
        self.assertEqual(chosen["path"], "/d/movie.mkv")

    def test_refuses_other_rejections(self):
        files = [import_file(rejections=[NOT_UPGRADE, {"reason": "Sample"}])]
        self.assertIn("Sample", select_import_file(files, 1, 20 * GB)[1])

    def test_refuses_wrong_movie(self):
        self.assertIsNotNone(select_import_file([import_file(movie={"id": 2})], 1, 20 * GB)[1])

    def test_refuses_file_that_is_not_smaller(self):
        self.assertIsNotNone(select_import_file([import_file(size=20 * GB)], 1, 20 * GB)[1])


if __name__ == "__main__":
    unittest.main()
