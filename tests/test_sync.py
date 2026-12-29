import contextlib
import io
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

import sync

TODAY = date(2026, 12, 29)
START = datetime(2026, 12, 29, 9, 0, tzinfo=timezone.utc)


def run(life="TERMINATED", result="SUCCESS"):
    return {"state": {"life_cycle_state": life, "result_state": result}, "start_time": START.timestamp() * 1000}


def entry(size, modified="2026-12-29T11:00:00+03:00"):
    return {"size": size, "last_modified": modified}


class SyncTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.raw = Path(temporary.name)

    def add(self, name, size=5):
        path = self.raw / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * size)
        return path

    def test_missing_days_end_yesterday(self):
        present = {TODAY - timedelta(days=back) for back in range(3, 40)}
        self.assertEqual(sync.missing_days(present, TODAY), [date(2026, 12, 27), date(2026, 12, 28)])
        self.assertEqual(len(sync.missing_days(set(), TODAY)), sync.LOOK_BACK_DAYS)

    def test_job_runs_only_when_needed(self):
        self.assertFalse(sync.needs_run(run(), START - timedelta(minutes=1)))
        self.assertFalse(sync.needs_run(run(), None))
        self.assertTrue(sync.needs_run(run(), START + timedelta(minutes=1)))
        self.assertTrue(sync.needs_run(run(result="FAILED"), None))
        self.assertTrue(sync.needs_run(None, None))

    def test_active_run(self):
        self.assertTrue(sync.is_active(run(life="RUNNING", result=None)))
        self.assertFalse(sync.is_active(run()))
        self.assertFalse(sync.is_active(None))

    def test_compare_finds_new_and_changed_files(self):
        same = self.add("line/date=2026-12-29/a.json.gz")
        changed = self.add("line/date=2026-12-29/b.json.gz", 6)
        new = self.add("stop/date=2026-12-29/c.json.gz")
        landing = {"line/date=2026-12-29": {"a.json.gz": entry(5), "b.json.gz": entry(5)}}
        with mock.patch.object(sync, "list_folder", lambda folder: landing.get(folder, {})):
            upload, newest = sync.compare([same, changed, new], self.raw)
        self.assertEqual(upload, [changed, new])
        self.assertEqual(newest, datetime(2026, 12, 29, 8, 0, tzinfo=timezone.utc))

    def test_checks_recent_and_never_uploaded_days(self):
        old = self.add("trip_archive/service_date=2026-01-01/trips.json.gz")
        self.add("trip_archive/service_date=2026-01-02/trips.json.gz")
        recent = self.add("trip_archive/service_date=2026-12-28/trips.json.gz")
        self.add("trip_archive/service_date=2026-12-28/trips.json.tmp")
        landing = {"trip_archive": {"service_date=2026-01-02": {}, "service_date=2026-12-28": {}}}
        with mock.patch.object(sync, "list_folder", lambda folder: landing.get(folder, {})):
            self.assertEqual(sync.files_to_check(self.raw, TODAY), [old, recent])

    def test_only_a_missing_folder_counts_as_empty(self):
        with mock.patch.object(sync, "cli", side_effect=sync.CliError("Error: no such directory: /x")):
            self.assertEqual(sync.list_folder("x"), {})
        with mock.patch.object(sync, "cli", side_effect=sync.CliError("not signed in")):
            with self.assertRaises(sync.CliError):
                sync.list_folder("x")

    def start(self, *arguments, failed=(), upload=(), last=None, job_ok=True):
        last = last or run()
        with (
            mock.patch.object(sys, "argv", ["sync.py", *arguments]),
            mock.patch.object(sync, "RAW", self.raw),
            mock.patch.object(sync, "download", return_value=list(failed)),
            mock.patch.object(sync, "find_job", return_value=1),
            mock.patch.object(sync, "last_run", return_value=last),
            mock.patch.object(sync, "files_to_check", return_value=[]),
            mock.patch.object(sync, "compare", return_value=(list(upload), None)),
            mock.patch.object(sync, "upload_file") as upload_file,
            mock.patch.object(sync, "run_job", return_value=job_ok) as run_job,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            try:
                sync.main()
                stopped = False
            except SystemExit:
                stopped = True
        return upload_file.call_count, run_job.call_count, stopped

    def test_whole_command(self):
        new = self.add("line/date=2026-12-29/a.json.gz")
        self.assertEqual(self.start(), (0, 0, False))
        self.assertEqual(self.start(upload=[new]), (1, 1, False))
        self.assertEqual(self.start("--dry-run", upload=[new]), (0, 0, False))
        self.assertEqual(self.start(upload=[new], job_ok=False), (1, 1, True))
        # A failed download is reported, but what did arrive is still loaded.
        self.assertEqual(self.start(upload=[new], failed=["trips"]), (1, 1, True))
        self.assertEqual(self.start(upload=[new], last=run("RUNNING", None)), (0, 0, True))


if __name__ == "__main__":
    unittest.main()
