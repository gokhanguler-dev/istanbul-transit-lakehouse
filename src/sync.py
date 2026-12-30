"""Bring everything up to date with one command.

    python3 src/sync.py              download, upload, run the job
    python3 src/sync.py --dry-run    only show what would be done

1. Downloads today's lists of lines and stops and the trips of the missing days
   until yesterday (Istanbul date). Days we already have are downloaded again 2, 3,
   7, 14 and 30 days later; if IETT changed a day, the new copy replaces ours.
2. Uploads the files that are not in the landing volume, have another size, or were
   written after the upload.
3. Runs the Databricks job once and waits for it, but only if a file is newer
   than the last successful run. Bronze holds back a day that looks incomplete;
   the command then loads the other days and ends with an error. It does so every
   time, also when there is nothing new, until the day is loaded.

Every step skips what is already done, so the command is safe to run again, also
after it was stopped halfway. It does not change the schedule of the job. It
needs the Databricks CLI, already signed in.
"""

import argparse
import csv
import json
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
RAW = PROJECT / "data" / "raw"
COLLECTOR = PROJECT / "src" / "collector"
LANDING = "dbfs:/Volumes/workspace/istanbul_transit/landing"
JOB_NAME = "istanbul_transit_daily"
ISTANBUL = timezone(timedelta(hours=3))  # no daylight saving time since 2016

FOLDERS = {"trip_archive": "service_date=*", "line": "date=*", "stop": "date=*", "gtfs": "date=*"}
UPLOADED = PROJECT / "data" / "sync" / "uploaded.json"  # files we have seen in the landing volume
CHECK_RESULTS = PROJECT / "data" / "archive_check" / "results.csv"
LOOK_BACK_DAYS = 31  # files of older days are not looked up again once they are in UPLOADED
RECHECK_AFTER_DAYS = (2, 3, 7, 14, 30)  # our own choice, until we know how late IETT changes a day
MAX_RANGE_DAYS = 31  # the limit of trip_archive.py
PARALLEL = 6
POLL_SECONDS = 10
MAX_WAIT_SECONDS = 5400  # three tasks of at most 30 minutes
MAX_FAILED_POLLS = 6  # one after the other


class CliError(RuntimeError):
    pass


def cli(*arguments: str) -> str:
    program = shutil.which("databricks") or str(Path.home() / ".local/bin/databricks")
    done = subprocess.run([program, *arguments], capture_output=True, text=True, timeout=600)
    if done.returncode:
        raise CliError(done.stderr.strip()[-500:])
    return done.stdout


def missing_days(present: set[date], today: date) -> list[date]:
    """Days without a file since our first day. Today is not over, so it does not count."""
    first = min(present, default=today - timedelta(days=LOOK_BACK_DAYS))
    days = [first + timedelta(days=n) for n in range((today - first).days)]
    return [day for day in days if day not in present]


def split_ranges(days: list[date]) -> list[tuple[date, date]]:
    """Cover the days with ranges that trip_archive.py accepts; it skips days we have."""
    ranges = []
    for day in days:
        if ranges and (day - ranges[-1][0]).days < MAX_RANGE_DAYS:
            ranges[-1] = (ranges[-1][0], day)
        else:
            ranges.append((day, day))
    return ranges


def days_to_recheck(last_seen: dict[date, date], today: date) -> list[date]:
    """Days that reached one of the ages in RECHECK_AFTER_DAYS since we last downloaded them."""
    return [
        day for day, seen in sorted(last_seen.items())
        if (today - day).days <= LOOK_BACK_DAYS
        and any(seen < day + timedelta(days=age) <= today for age in RECHECK_AFTER_DAYS)
    ]


def last_downloads(raw: Path, results: Path) -> dict[date, date]:
    """Day -> the Istanbul date on which we last downloaded or compared it."""
    seen = {
        day_of(path.parent): datetime.fromtimestamp(path.stat().st_mtime, ISTANBUL).date()
        for path in (raw / "trip_archive").glob("service_date=*/trips.json.gz")
    }
    if results.exists():
        with results.open(newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                day = date.fromisoformat(row["service_date"])
                checked = datetime.fromisoformat(row["checked_at"]).astimezone(ISTANBUL).date()
                if day in seen:
                    seen[day] = max(seen[day], checked)
    return seen


def day_of(folder: Path) -> date:
    return date.fromisoformat(folder.name.split("=")[1])


def list_folder(folder: str) -> dict[str, dict]:
    """Name -> size and time of the files in a landing folder; empty if it does not exist."""
    try:
        entries = json.loads(cli("fs", "ls", "-l", f"{LANDING}/{folder}", "-o", "json") or "[]")
    except CliError as error:
        if "no such directory" in str(error):
            return {}
        raise
    return {entry["name"]: entry for entry in entries or []}


def fingerprint(path: Path) -> list[int]:
    return [path.stat().st_size, path.stat().st_mtime_ns]


def read_uploaded() -> dict[str, list[int]]:
    return json.loads(UPLOADED.read_text()) if UPLOADED.exists() else {}


def remember_uploaded(files: list[Path], raw: Path) -> None:
    """Note the files that are complete in the landing volume; written in one step."""
    known = read_uploaded() | {path.relative_to(raw).as_posix(): fingerprint(path) for path in files}
    UPLOADED.parent.mkdir(parents=True, exist_ok=True)
    temporary = UPLOADED.with_suffix(".tmp")
    temporary.write_text(json.dumps(known, indent=0, sort_keys=True))
    temporary.replace(UPLOADED)


def files_to_check(raw: Path, today: date, known: dict[str, list[int]]) -> list[Path]:
    """All files, except old ones that we know are complete in the landing volume.

    A folder that exists there proves nothing: an upload can stop after making the folder.
    """
    files = []
    for name, pattern in FOLDERS.items():
        uploaded = list_folder(name)
        for folder in sorted((raw / name).glob(pattern)):
            is_recent = folder.name not in uploaded or (today - day_of(folder)).days <= LOOK_BACK_DAYS
            files += [
                path for path in sorted(folder.iterdir())
                if re.search(r"\.(json|csv)(\.gz)?$", path.name)
                and (is_recent or known.get(path.relative_to(raw).as_posix()) != fingerprint(path))
            ]
    return files


def compare(files: list[Path], raw: Path) -> tuple[list[Path], datetime | None]:
    """Return the files to upload, and the time of the newest file that is already there."""
    folders = sorted({path.parent.relative_to(raw).as_posix() for path in files})
    with ThreadPoolExecutor(PARALLEL) as pool:
        there = dict(zip(folders, pool.map(list_folder, folders)))
    upload, times = [], []
    for path in files:
        entry = there[path.parent.relative_to(raw).as_posix()].get(path.name)
        there_since = datetime.fromisoformat(entry["last_modified"]) if entry else None
        written = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
        if entry is None or entry["size"] != path.stat().st_size or written > there_since:
            upload.append(path)
        else:
            times.append(there_since)
    return upload, max(times, default=None)


def upload_file(path: Path, raw: Path) -> None:
    folder = path.parent.relative_to(raw).as_posix()
    cli("fs", "mkdir", f"{LANDING}/{folder}")
    cli("fs", "cp", "--overwrite", str(path), f"{LANDING}/{folder}/{path.name}")
    if list_folder(folder)[path.name]["size"] != path.stat().st_size:
        raise CliError(f"{folder}/{path.name} has another size after the upload")


def find_job() -> int:
    jobs = json.loads(cli("jobs", "list", "--name", JOB_NAME, "-o", "json"))
    if len(jobs) != 1:
        raise CliError(f"expected one job with the name {JOB_NAME}, found {len(jobs)}")
    return jobs[0]["job_id"]


def last_run(job_id: int) -> dict | None:
    runs = json.loads(cli("jobs", "list-runs", "--job-id", str(job_id), "--limit", "1", "-o", "json"))
    return runs[0] if runs else None


def is_active(run: dict | None) -> bool:
    return run is not None and run["state"]["life_cycle_state"] not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")


def needs_run(run: dict | None, newest_file: datetime | None) -> bool:
    """True if the last run failed, or started before the newest file arrived."""
    if run is None or run["state"].get("result_state") != "SUCCESS":
        return True
    started = datetime.fromtimestamp(run["start_time"] / 1000, timezone.utc)
    return newest_file is not None and newest_file > started


def held_back(run_id: int | str) -> str:
    """What Bronze said in this run about days that it did not load; empty if there are none.

    Every run tries all waiting days again, so the last run knows all of them.
    """
    run = json.loads(cli("jobs", "get-run", str(run_id), "-o", "json"))  # list-runs does not give the tasks
    attempts = [task for task in run.get("tasks", []) if task["task_key"] == "bronze"]
    if not attempts:
        raise CliError(f"run {run_id} has no task with the name bronze")
    newest = max(attempts, key=lambda task: task.get("attempt_number", 0))  # a repaired run has more than one
    output = json.loads(cli("jobs", "get-run-output", str(newest["run_id"]), "-o", "json"))
    return output.get("notebook_output", {}).get("result") or ""


def run_job(job_id: int) -> tuple[bool, str]:
    """Run the job; return if it succeeded, and what was held back."""
    run_id = str(json.loads(cli("jobs", "run-now", str(job_id), "--no-wait", "-o", "json"))["run_id"])
    print("Job started, run", run_id, flush=True)
    deadline, failed_polls, shown = time.monotonic() + MAX_WAIT_SECONDS, 0, set()
    while time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        try:
            run = json.loads(cli("jobs", "get-run", run_id, "-o", "json"))
            failed_polls = 0
        except (CliError, json.JSONDecodeError, subprocess.TimeoutExpired):
            failed_polls += 1  # the job itself goes on
            if failed_polls == MAX_FAILED_POLLS:
                raise
            continue
        for task in run.get("tasks", []):
            result = task["state"].get("result_state")
            if result and task["task_key"] not in shown:
                shown.add(task["task_key"])
                seconds = task.get("execution_duration", 0) // 1000
                print(f"  {task['task_key']}: {result}, {seconds} seconds", flush=True)
        if not is_active(run):
            is_ok = run["state"].get("result_state") == "SUCCESS"
            return is_ok, held_back(run_id) if is_ok else ""
    raise CliError(f"run {run_id} is still not finished; look at it in Databricks")


def download(today: date, dry_run: bool) -> list[str]:
    """Run the two download scripts; return the names of the parts that failed."""
    present = {day_of(path.parent) for path in (RAW / "trip_archive").glob("service_date=*/trips.json.gz")}
    days = missing_days(present, today)
    recheck = days_to_recheck(last_downloads(RAW, CHECK_RESULTS), today)
    print("Missing trip days:", ", ".join(map(str, days)) or "none", flush=True)
    print("Days to compare with the source again:", ", ".join(map(str, recheck)) or "none", flush=True)
    if dry_run:
        for name in ("line", "stop"):
            here = any((RAW / name / f"date={today}").glob("*.json*"))
            print(f"List of today, {name}:", "here" if here else "missing")
        return []
    commands = [("lists", "line_stop_lists.py")]  # first: a missed day is lost for good
    commands += [("trips", "trip_archive.py", str(first), str(last)) for first, last in split_ranges(days)]
    if recheck:
        commands.append(("changed days", "check_archive_changes.py", "--update", *map(str, recheck)))
    failed = []
    for name, script, *arguments in commands:
        done = subprocess.run([sys.executable, str(COLLECTOR / script), *arguments], cwd=PROJECT)
        if done.returncode and name not in failed:
            failed.append(name)
    return failed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="only show what would be done")
    args = parser.parse_args()
    today = datetime.now(ISTANBUL).date()

    print("1. Download", flush=True)
    failed = download(today, args.dry_run)

    print("2. Upload", flush=True)
    job_id = find_job()
    run = last_run(job_id)
    if is_active(run):
        raise SystemExit("The job is running now. Run the same command again when it is finished.")
    files = files_to_check(RAW, today, read_uploaded())
    upload, newest_file = compare(files, RAW)
    for path in upload:
        print("  " + path.relative_to(RAW).as_posix(), flush=True)
    print(len(upload), "files to upload", flush=True)
    if not args.dry_run:
        with ThreadPoolExecutor(PARALLEL) as pool:
            list(pool.map(lambda path: upload_file(path, RAW), upload))
        remember_uploaded(files, RAW)

    print("3. Job", flush=True)
    is_ok, problem = True, ""
    if not upload and not needs_run(run, newest_file):
        print("Nothing new since the last successful run")
        problem = held_back(run["run_id"]) if run else ""
    elif args.dry_run:
        print("The job would run")
    else:
        is_ok, problem = run_job(job_id)
    if not is_ok:
        raise SystemExit("The job FAILED. Look at the run in Databricks.")
    if problem:
        print("NOT LOADED, the other days are:", problem, flush=True)

    if failed:
        raise SystemExit(f"Not downloaded completely: {', '.join(failed)}. Run the same command again later.")
    if problem:
        raise SystemExit("Some days are held back. They are tried again when the job runs next.")
    print("Nothing was changed" if args.dry_run else "Everything is up to date")


if __name__ == "__main__":
    try:
        main()
    except (CliError, subprocess.TimeoutExpired) as error:
        raise SystemExit(f"Databricks CLI: {error}")
