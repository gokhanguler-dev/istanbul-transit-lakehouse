import gzip
import json
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock
from xml.sax.saxutils import escape

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from collector import fleet_positions as fp  # noqa: E402

VEHICLE = {"Operator": "İETT", "Garaj": None, "KapiNo": "A-001", "Saat": "15:24:55",
           "Boylam": "28.99", "Enlem": "41.03", "Hiz": "0", "Plaka": "34 TEST 34"}


def soap(payload):
    return (f'<Envelope><Body><R xmlns="{fp.NAMESPACE}"><{fp.METHOD}Result>'
            f"{escape(json.dumps(payload))}</{fp.METHOD}Result></R></Body></Envelope>").encode()


class ParseTest(unittest.TestCase):
    def test_drops_plate_and_unknown_fields(self):
        row = fp.parse(soap([VEHICLE | {"DriverName": "x"}]))[0]
        self.assertEqual(set(row), set(fp.KEPT_FIELDS))
        self.assertEqual(row["Operator"], "İETT")

    def test_rejects_bad_responses(self):
        for body in (soap([]), soap({"error": 1}), soap([{"Other": 1}]),
                     b"<html>busy</html>", b"not xml", b"<!DOCTYPE x><x/>"):
            with self.subTest(body=body[:30]), self.assertRaises(Exception):
                fp.parse(body)


class CollectTest(unittest.TestCase):
    def test_writes_partitioned_file_without_plate(self):
        at = datetime(2026, 12, 27, 22, 5, 9, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as folder:
            path = fp.write(fp.parse(soap([VEHICLE])), at, Path(folder))
            self.assertEqual(str(path.relative_to(folder)),
                             "date=2026-12-27/hour=22/20261227T220509Z.json.gz")
            text = gzip.decompress(path.read_bytes()).decode()
            self.assertNotIn("34 TEST", text)
            self.assertEqual(json.loads(text)["vehicle_count"], 1)
            self.assertEqual(len(list(path.parent.iterdir())), 1)

    def test_refuses_to_fill_the_disk(self):
        with mock.patch.object(fp.shutil, "disk_usage",
                               return_value=mock.Mock(free=1)), \
             mock.patch.object(fp, "fetch") as fetch, self.assertRaises(OSError):
            fp.collect_once(Path("/"))
        fetch.assert_not_called()

    def test_keeps_going_after_a_failure(self):
        stop, calls = threading.Event(), []

        def poll(_):
            calls.append(1)
            if len(calls) == 1:
                raise TimeoutError("slow")
            stop.set()

        with mock.patch.object(fp, "collect_once", poll), \
             mock.patch.object(fp, "next_delay", return_value=0), \
             self.assertLogs(fp.log, "WARNING"):
            fp.run(Path("/"), stop)
        self.assertEqual(len(calls), 2)

    def test_delay(self):
        self.assertEqual(fp.next_delay(0, 2), 58)
        self.assertEqual(fp.next_delay(1, 30), 30)
        self.assertEqual(fp.next_delay(2, 1), 120)
        self.assertEqual(fp.next_delay(50, 1), fp.MAX_BACKOFF_SECONDS)


if __name__ == "__main__":
    unittest.main()
