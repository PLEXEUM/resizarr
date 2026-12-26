"""Run with: python -m unittest discover tests"""
import unittest

from app.core.downloads import describe_download, parse_time_left

GB = 1024 ** 3


def item(**changes):
    return {"status": "downloading", "trackedDownloadState": "downloading", "size": 4 * GB, "sizeleft": 3 * GB,
            "timeleft": "01:02:03", **changes}


class DescribeDownloadTest(unittest.TestCase):
    def describe(self, **changes):
        return describe_download(item(**changes), "Radarr")

    def test_downloading(self):
        self.assertEqual(self.describe(), {"state": "downloading", "percent": 25.0, "size_gb": 4.0,
                                           "seconds_left": 3723, "message": None})

    def test_unfinished_download_never_shows_100_percent(self):
        self.assertEqual(self.describe(sizeleft=1)["percent"], 99.9)

    def test_stalled_download_is_a_problem(self):
        result = self.describe(status="warning", errorMessage="The download is stalled with no connections")
        self.assertEqual((result["state"], result["message"], result["seconds_left"]),
                         ("problem", "The download is stalled with no connections", None))

    def test_size_is_not_known_yet(self):
        result = self.describe(status="queued", size=0, sizeleft=0, errorMessage="qBittorrent is downloading metadata")
        self.assertEqual((result["state"], result["percent"], result["size_gb"]), ("waiting", 0, None))

    def test_finished_download_is_importing(self):
        for changes in ({"status": "completed"}, {"trackedDownloadState": "importBlocked"}):
            result = self.describe(sizeleft=0, **changes)
            self.assertEqual((result["state"], result["percent"]), ("importing", 100))

    def test_not_in_queue(self):
        self.assertEqual(describe_download(None, "Sonarr")["message"], "Not in Sonarr's queue yet")

    def test_time_left(self):
        self.assertEqual(parse_time_left("00:10:00"), 600)
        self.assertEqual(parse_time_left("2.03:00:00"), 183600)
        for value in (None, "", "unknown"):
            self.assertIsNone(parse_time_left(value))


if __name__ == "__main__":
    unittest.main()
