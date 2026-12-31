import contextlib
import io
import json
import os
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
    return {"state": {"life_cycle_state": life, "result_state": result}, "start_time": START.timestamp() * 1000,
            "run_id": 7}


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
        os.utime(path, (START.timestamp() - 7200,) * 2)  # written before the upload in entry()
        return path

    def test_missing_days_end_yesterday(self):
        present = {TODAY - timedelta(days=back) for back in range(3, 40)}
        self.assertEqual(sync.missing_days(present, TODAY), [date(2026, 12, 27), date(2026, 12, 28)])
        self.assertEqual(len(sync.missing_days(set(), TODAY)), sync.LOOK_BACK_DAYS)

    def test_a_long_pause_is_filled_completely(self):
        missing = sync.missing_days({date(2026, 10, 1)}, TODAY)
        self.assertEqual((missing[0], missing[-1], len(missing)), (date(2026, 10, 2), date(2026, 12, 28), 88))
        ranges = sync.split_ranges(missing)
        self.assertEqual(len(ranges), 3)
        self.assertTrue(all((last - first).days < sync.MAX_RANGE_DAYS for first, last in ranges))
        covered = [first + timedelta(days=n) for first, last in ranges for n in range((last - first).days + 1)]
        self.assertEqual(covered, missing)

    def test_days_are_compared_again_at_fixed_ages(self):
        day = date(2026, 12, 20)
        due = [
            (today - day).days for today in (day + timedelta(days=n) for n in range(1, 90))
            if sync.days_to_recheck({day: today - timedelta(days=1)}, today)
        ]
        self.assertEqual(due, [2, 3, 7, 14, 30, 45, 60])
        # A computer that was off catches up, but only once a day.
        self.assertEqual(sync.days_to_recheck({day: date(2026, 12, 21)}, TODAY), [day])
        self.assertEqual(sync.days_to_recheck({day: TODAY}, TODAY), [])
        # Also when the last age passed while it was off; an older day is then left alone.
        self.assertEqual(sync.days_to_recheck({day: TODAY}, day + timedelta(days=75)), [day])
        self.assertEqual(sync.days_to_recheck({day: day + timedelta(days=60)}, day + timedelta(days=75)), [])

    def test_last_download_is_the_newest_of_file_and_check(self):
        self.add("trip_archive/service_date=2026-12-20/trips.json.gz")
        results = self.raw / "results.csv"
        results.write_text("checked_at,service_date\n2026-12-30T22:30:00+00:00,2026-12-20\n")
        seen = sync.last_downloads(self.raw, results)
        self.assertEqual(seen, {date(2026, 12, 20): date(2026, 12, 31)})  # already the next day in Istanbul
        self.assertEqual(sync.last_downloads(self.raw, self.raw / "none.csv"), {date(2026, 12, 20): TODAY})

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

    def test_a_file_with_the_same_size_but_a_newer_time_is_uploaded(self):
        path = self.add("trip_archive/service_date=2026-12-20/trips.json.gz")
        landing = {"trips.json.gz": entry(5)}
        with mock.patch.object(sync, "list_folder", return_value=landing):
            self.assertEqual(sync.compare([path], self.raw)[0], [])
            os.utime(path, (START.timestamp(),) * 2)
            self.assertEqual(sync.compare([path], self.raw)[0], [path])

    def test_old_files_are_checked_until_they_are_known_to_be_complete(self):
        old = self.add("trip_archive/service_date=2026-01-01/trips.json.gz")
        half = self.add("trip_archive/service_date=2026-01-02/trips.json.gz")  # the folder exists, the file may not
        done = self.add("trip_archive/service_date=2026-01-03/trips.json.gz")
        recent = self.add("trip_archive/service_date=2026-12-28/trips.json.gz")
        self.add("trip_archive/service_date=2026-12-28/trips.json.tmp")
        landing = {"trip_archive": {f"service_date={day}": {} for day in ("2026-01-02", "2026-01-03", "2026-12-28")}}
        with (
            mock.patch.object(sync, "list_folder", lambda folder: landing.get(folder, {})),
            mock.patch.object(sync, "UPLOADED", self.raw / "sync" / "uploaded.json"),
        ):
            self.assertEqual(sync.read_uploaded(), {})
            sync.remember_uploaded([done, recent], self.raw)
            known = sync.read_uploaded()
            self.assertEqual(sync.files_to_check(self.raw, TODAY, known), [old, half, recent])
            os.utime(done, (START.timestamp(),) * 2)  # replaced after a change at the source
            self.assertEqual(sync.files_to_check(self.raw, TODAY, known), [old, half, done, recent])
            del landing["trip_archive"]["service_date=2026-01-03"]
            sync.remember_uploaded([done], self.raw)
            self.assertIn(done, sync.files_to_check(self.raw, TODAY, sync.read_uploaded()))

    def test_held_back_days_come_from_the_last_bronze_attempt(self):
        bronze = {"task_key": "bronze", "run_id": 1}
        answers = {
            "7": {"tasks": [{"task_key": "gold", "run_id": 3}, bronze, {**bronze, "run_id": 5, "attempt_number": 1}]},
            "8": {"tasks": [bronze]},
            "9": {"tasks": []},
            "5": {"notebook_output": {"result": "x"}},
            "1": {"notebook_output": {}},
        }
        with mock.patch.object(sync, "cli", lambda *arguments: json.dumps(answers[arguments[2]])):
            self.assertEqual(sync.held_back(7), "x")
            self.assertEqual(sync.held_back(8), "")
            with self.assertRaises(sync.CliError):
                sync.held_back(9)

    def test_only_a_missing_folder_counts_as_empty(self):
        with mock.patch.object(sync, "cli", side_effect=sync.CliError("Error: no such directory: /x")):
            self.assertEqual(sync.list_folder("x"), {})
        with mock.patch.object(sync, "cli", side_effect=sync.CliError("not signed in")):
            with self.assertRaises(sync.CliError):
                sync.list_folder("x")

    def start(self, *arguments, failed=(), upload=(), last=None, job_ok=True, problem="", waiting=""):
        last = last or run()
        with (
            mock.patch.object(sys, "argv", ["sync.py", *arguments]),
            mock.patch.object(sync, "RAW", self.raw),
            mock.patch.object(sync, "download", return_value=list(failed)),
            mock.patch.object(sync, "find_job", return_value=1),
            mock.patch.object(sync, "last_run", return_value=last),
            mock.patch.object(sync, "files_to_check", return_value=[]),
            mock.patch.object(sync, "compare", return_value=(list(upload), None)),
            mock.patch.object(sync, "UPLOADED", self.raw / "uploaded.json"),
            mock.patch.object(sync, "upload_file") as upload_file,
            mock.patch.object(sync, "held_back", return_value=waiting),
            mock.patch.object(sync, "run_job", return_value=(job_ok, problem)) as run_job,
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
        # A day that still waits is reported again, also when there is nothing new.
        self.assertEqual(self.start(waiting="2026-12-28: only 5 trips"), (0, 0, True))
        self.assertEqual(self.start(upload=[new]), (1, 1, False))
        self.assertEqual(self.start("--dry-run", upload=[new]), (0, 0, False))
        self.assertEqual(self.start(upload=[new], job_ok=False), (1, 1, True))
        self.assertEqual(self.start(upload=[new], problem="2026-12-28: only 5 trips"), (1, 1, True))
        # A failed download is reported, but what did arrive is still loaded.
        self.assertEqual(self.start(upload=[new], failed=["trips"]), (1, 1, True))
        self.assertEqual(self.start(upload=[new], last=run("RUNNING", None)), (0, 0, True))


if __name__ == "__main__":
    unittest.main()
