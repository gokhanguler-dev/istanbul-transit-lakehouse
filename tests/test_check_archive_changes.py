import contextlib
import csv
import gzip
import io
import json
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from collector import check_archive_changes, trip_archive
from collector.check_archive_changes import compare

DAY = date(2026, 12, 20)


def trip(trip_id, status="T"):
    return {"NGOREVID": trip_id, "SGOREVDURUM": status}


class CompareTest(unittest.TestCase):
    def test_order_does_not_matter(self):
        result = compare([trip(1), trip(2)], [trip(2), trip(1)])
        self.assertEqual((result["added"], result["removed"], result["changed"]), (0, 0, 0))

    def test_counts_every_kind_of_change(self):
        result = compare([trip(1), trip(2), trip(3)], [trip(1), trip(2, "I"), trip(4)])
        self.assertEqual((result["added"], result["removed"], result["changed"]), (1, 1, 1))
        self.assertEqual(result["changed_fields"], "SGOREVDURUM=1")


class UpdateTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.raw, self.kept = Path(temporary.name) / "raw", Path(temporary.name) / "check"
        self.old = [trip(n) for n in range(100)]
        self.file = trip_archive.write(json.dumps(self.old), DAY, self.raw)

    def check(self, new, update=True):
        with (
            mock.patch.object(check_archive_changes, "RAW", self.raw),
            mock.patch.object(check_archive_changes, "CHECK", self.kept),
            mock.patch.object(trip_archive, "download", return_value=(json.dumps(new), len(new))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            return check_archive_changes.check(DAY, update)

    def in_raw(self):
        return json.loads(gzip.decompress(self.file.read_bytes()))

    def results(self):
        with (self.kept / "results.csv").open(newline="") as file:
            return list(csv.DictReader(file))

    def test_changed_day_replaces_the_raw_file_and_keeps_the_old_one(self):
        new = [trip(0, "I"), *self.old[1:]]
        self.assertTrue(self.check(new))
        self.assertEqual(self.in_raw(), new)
        kept = list(self.kept.glob("replaced/service_date=2026-12-20/*.json.gz"))
        self.assertEqual([json.loads(gzip.decompress(path.read_bytes())) for path in kept], [self.old])
        self.assertEqual(self.results()[0]["changed"], "1")

    def test_the_same_day_in_another_order_is_not_written_again(self):
        before = self.file.stat().st_mtime_ns
        self.assertTrue(self.check(self.old[::-1]))
        self.assertEqual(self.file.stat().st_mtime_ns, before)
        self.assertEqual(len(self.results()), 1)

    def test_a_copy_that_lost_many_trips_is_not_used(self):
        self.assertFalse(self.check(self.old[:90]))
        self.assertEqual(self.in_raw(), self.old)
        self.assertEqual(self.results()[0]["removed"], "10")

    def test_nothing_is_replaced_without_update(self):
        self.assertTrue(self.check([trip(0, "I"), *self.old[1:]], update=False))
        self.assertEqual(self.in_raw(), self.old)


if __name__ == "__main__":
    unittest.main()
