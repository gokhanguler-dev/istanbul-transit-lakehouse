import gzip
import json
import sys
import tempfile
import unittest
import urllib.error
from datetime import date
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from collector import trip_archive

DAY = date(2026, 12, 25)


def response(trips):
    name = trip_archive.METHOD
    return (
        f'<r xmlns="{trip_archive.NAMESPACE}"><{name}Result>{json.dumps(trips)}</{name}Result></r>'
    ).encode()


class TripArchiveTest(unittest.TestCase):
    def test_reads_trips(self):
        _, count = trip_archive.parse(response([{"NKAYITGUNU": 20261225}] * 3), DAY)
        self.assertEqual(count, 3)

    def test_rejects_empty_day(self):
        with self.assertRaises(ValueError):
            trip_archive.parse(response([]), DAY)

    def test_rejects_another_day(self):
        with self.assertRaises(ValueError):
            trip_archive.parse(response([{"NKAYITGUNU": 20261224}]), DAY)

    def test_file_keeps_the_text_unchanged(self):
        with tempfile.TemporaryDirectory() as folder:
            target = trip_archive.write('[{"a": "Ş"}]', DAY, Path(folder))
            self.assertEqual(gzip.decompress(target.read_bytes()).decode(), '[{"a": "Ş"}]')
            self.assertEqual(target.parent.name, "service_date=2026-12-25")

    def test_tries_again_after_a_temporary_error(self):
        answers = [TimeoutError(), b"<cut off", response([{"NKAYITGUNU": 20261225}])]
        with mock.patch.object(trip_archive, "fetch", side_effect=answers), mock.patch("time.sleep") as sleep:
            _, count = trip_archive.download(DAY)
        self.assertEqual((count, [c.args[0] for c in sleep.call_args_list]), (1, [5, 20]))

    def test_does_not_repeat_a_wrong_answer(self):
        not_found = urllib.error.HTTPError("", 404, "", {}, None)
        for answer in [not_found, response([])]:
            with mock.patch.object(trip_archive, "fetch", side_effect=[answer]) as fetch:
                with self.assertRaises((ValueError, urllib.error.HTTPError)):
                    trip_archive.download(DAY)
            self.assertEqual(fetch.call_count, 1)

    def test_gives_up_after_the_last_try(self):
        with mock.patch.object(trip_archive, "fetch", side_effect=TimeoutError) as fetch, mock.patch("time.sleep"):
            with self.assertRaises(TimeoutError):
                trip_archive.download(DAY)
        self.assertEqual(fetch.call_count, 4)


if __name__ == "__main__":
    unittest.main()
