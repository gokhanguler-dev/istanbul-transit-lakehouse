"""Does IETT change old days of the trip archive afterwards?

Downloads a day again and compares it, trip by trip, with the copy we already
have. The order of the trips does not matter. Our raw files are never changed.
A day we do not have yet is saved as a first copy under data/archive_check, to
be compared next time. Every result is added to data/archive_check/results.csv.

    python3 src/collector/check_archive_changes.py 2026-12-10 2026-12-25
"""

import argparse
import csv
import gzip
import json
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("days", nargs="+", type=date.fromisoformat)
    days = parser.parse_args().days
    if len(days) > trip_archive.MAX_DAYS:
        parser.error(f"choose at most {trip_archive.MAX_DAYS} days")

    for day in days:
        text, count = trip_archive.download(day)
        path = first_copy(day)
        if path is None:
            trip_archive.write(text, day, CHECK)
            print(day, count, "trips: first copy saved, nothing to compare yet", flush=True)
        else:
            old = json.loads(gzip.decompress(path.read_bytes()))
            row = {
                "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "service_date": day,
                "first_copy_at": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(timespec="seconds"),
                "trips": count,
                **compare(old, json.loads(text)),
            }
            CHECK.mkdir(parents=True, exist_ok=True)
            results = CHECK / "results.csv"
            is_new = not results.exists()
            with results.open("a", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, COLUMNS)
                if is_new:
                    writer.writeheader()
                writer.writerow(row)
            print(day, {name: row[name] for name in COLUMNS[3:]}, flush=True)
        time.sleep(trip_archive.PAUSE_SECONDS)


if __name__ == "__main__":
    main()
