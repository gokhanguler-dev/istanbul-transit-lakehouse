"""Does IETT change old days of the trip archive afterwards?

Downloads a day again and compares it, trip by trip, with the copy we already
have. The order of the trips does not matter. Our raw files are not changed.
A day we do not have yet is saved as a first copy under data/archive_check, to
be compared next time. Every result is added to data/archive_check/results.csv.

    python3 src/collector/check_archive_changes.py 2026-12-10 2026-12-25

With --update a changed day replaces our raw file, and the old file is kept
under data/archive_check/replaced. A new copy that lost more than 5% of its trips
is probably broken and never replaces anything.
"""

import argparse
import csv
import gzip
import json
import shutil
import time
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

try:
    from collector import trip_archive
except ImportError:  # started as a script
    import trip_archive

RAW = Path("data/raw/trip_archive")
CHECK = Path("data/archive_check")
MIN_SHARE = 0.95  # of the trips we already have
COLUMNS = ["checked_at", "service_date", "first_copy_at", "trips", "added", "removed", "changed", "changed_fields"]


def compare(old: list[dict], new: list[dict]) -> dict:
    """Count added, removed and changed trips, and which fields changed."""
    before = {trip["NGOREVID"]: trip for trip in old}
    after = {trip["NGOREVID"]: trip for trip in new}
    fields, changed = Counter(), 0
    for trip_id in before.keys() & after.keys():
        a, b = before[trip_id], after[trip_id]
        different = [name for name in a.keys() | b.keys() if a.get(name) != b.get(name)]
        changed += bool(different)
        fields.update(different)
    return {
        "added": len(after.keys() - before.keys()),
        "removed": len(before.keys() - after.keys()),
        "changed": changed,
        "changed_fields": " ".join(f"{name}={n}" for name, n in fields.most_common()),
    }


def first_copy(day: date) -> Path | None:
    for root in (RAW, CHECK):
        path = root / f"service_date={day}" / "trips.json.gz"
        if path.exists():
            return path
    return None


def add_result(row: dict) -> None:
    CHECK.mkdir(parents=True, exist_ok=True)
    results = CHECK / "results.csv"
    is_new = not results.exists()
    with results.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, COLUMNS)
        if is_new:
            writer.writeheader()
        writer.writerow(row)


def replace_raw(text: str, day: date) -> None:
    """Keep the old raw file under its own time, then write the new one."""
    old = RAW / f"service_date={day}" / "trips.json.gz"
    written_at = datetime.fromtimestamp(old.stat().st_mtime, timezone.utc)
    kept = CHECK / "replaced" / f"service_date={day}" / f"trips_{written_at:%Y%m%dT%H%M%SZ}.json.gz"
    kept.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(old, kept)
    trip_archive.write(text, day, RAW)


def check(day: date, update: bool = False) -> bool:
    """Compare one day with the source; return False if the new copy cannot be trusted."""
    text, count = trip_archive.download(day)
    path = first_copy(day)
    if path is None:
        trip_archive.write(text, day, CHECK)
        print(day, count, "trips: first copy saved, nothing to compare yet", flush=True)
        return True
    first_copy_at = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(timespec="seconds")
    old = json.loads(gzip.decompress(path.read_bytes()))
    result = compare(old, json.loads(text))
    is_complete = count >= MIN_SHARE * len(old)
    if update and is_complete and path.is_relative_to(RAW) and any(result.values()):
        replace_raw(text, day)
        print(day, "CHANGED: our raw file was replaced, the old one is kept", flush=True)
    row = {
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "service_date": day,
        "first_copy_at": first_copy_at,
        "trips": count,
        **result,
    }
    add_result(row)
    print(day, {name: row[name] for name in COLUMNS[3:]}, flush=True)
    if not is_complete:
        print(day, f"NOT USED: {count} trips now, we have {len(old)}", flush=True)
    return is_complete


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("days", nargs="+", type=date.fromisoformat)
    parser.add_argument("--update", action="store_true", help="replace our raw file if the day changed")
    args = parser.parse_args()
    days = args.days
    if len(days) > trip_archive.MAX_DAYS:
        parser.error(f"choose at most {trip_archive.MAX_DAYS} days")

    failed = []
    for day in days:
        try:
            is_ok = check(day, args.update)
        except Exception as error:
            print(day, f"FAILED, {type(error).__name__}: {error}", flush=True)
            is_ok = False
        if not is_ok:
            failed.append(str(day))
        time.sleep(trip_archive.PAUSE_SECONDS)
    if failed:
        raise SystemExit(f"Not checked: {', '.join(failed)}")


if __name__ == "__main__":
    main()
