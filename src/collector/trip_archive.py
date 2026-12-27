"""Download the IETT trip archive, one compressed raw file per service day.

    data/raw/trip_archive/service_date=YYYY-MM-DD/trips.json.gz

The JSON text is stored exactly as the source sent it. Days that already exist
are skipped, so the command is safe to run again.

    python3 src/collector/trip_archive.py 2026-12-19 2026-12-24
"""

import argparse
import gzip
import http.client
import json
import os
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import date, timedelta
from pathlib import Path

URL = "https://api.ibb.gov.tr/iett/ibb/ibb360.asmx"
METHOD = "GetIettArsivGorev_json"
NAMESPACE = "http://tempuri.org/"

TIMEOUT_SECONDS = 90
MAX_RESPONSE_BYTES = 100_000_000
PAUSE_SECONDS = 2
RETRY_WAITS = (5, 20, 60)  # seconds before the second, third and fourth try
MAX_FAILED_IN_A_ROW = 3  # then the source is probably down
MAX_DAYS = 31  # a full-history load should be a deliberate decision


def fetch(day: date) -> bytes:
    envelope = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body>'
        f'<{METHOD} xmlns="{NAMESPACE}"><Tarih>{day:%Y%m%d}</Tarih></{METHOD}>'
        "</soap:Body></soap:Envelope>"
    )
    request = urllib.request.Request(
        URL,
        data=envelope.encode(),
        headers={
            "Content-Type": "text/xml; charset=utf-8",
            "SOAPAction": f'"{NAMESPACE}{METHOD}"',
            "User-Agent": "transit-archive-loader/0.1",
        },
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        body = response.read(MAX_RESPONSE_BYTES + 1)
    if len(body) > MAX_RESPONSE_BYTES:
        raise ValueError("response is larger than expected")
    return body


def parse(body: bytes, day: date) -> tuple[str, int]:
    """Return the JSON text and its number of trips, after basic checks."""
    if b"<!DOCTYPE" in body:
        raise ValueError("unexpected DOCTYPE in response")
    result = ET.fromstring(body).find(f".//{{{NAMESPACE}}}{METHOD}Result")
    if result is None or not result.text:
        raise ValueError("response has no result element")
    trips = json.loads(result.text)
    if not isinstance(trips, list) or not trips:
        raise ValueError("response has no trips")
    other_days = {trip["NKAYITGUNU"] for trip in trips} - {int(f"{day:%Y%m%d}")}
    if other_days:
        raise ValueError(f"response has trips of other days: {sorted(other_days)[:3]}")
    return result.text, len(trips)


def is_temporary(error: Exception) -> bool:
    """Network trouble, a busy server or a cut-off answer; a wrong answer is not temporary."""
    if isinstance(error, urllib.error.HTTPError):
        return error.code == 429 or error.code >= 500
    return isinstance(error, (OSError, http.client.HTTPException, ET.ParseError, json.JSONDecodeError))


def download(day: date) -> tuple[str, int]:
    """Fetch and check one day; try again, with longer waits, after a temporary error."""
    for wait in (*RETRY_WAITS, None):
        try:
            return parse(fetch(day), day)
        except Exception as error:
            if wait is None or not is_temporary(error):
                raise
            print(day, f"{type(error).__name__}: trying again in {wait} seconds", flush=True)
            time.sleep(wait)


def write(text: str, day: date, root: Path) -> Path:
    """Write one day atomically, so readers never see a partial file."""
    folder = root / f"service_date={day:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / "trips.json.gz"
    temporary = target.with_suffix(".tmp")
    temporary.write_bytes(gzip.compress(text.encode()))
    os.replace(temporary, target)
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("first_day", type=date.fromisoformat)
    parser.add_argument("last_day", type=date.fromisoformat)
    parser.add_argument("--output", type=Path, default=Path("data/raw/trip_archive"))
    args = parser.parse_args()

    days = (args.last_day - args.first_day).days + 1
    if not 1 <= days <= MAX_DAYS:
        parser.error(f"choose between 1 and {MAX_DAYS} days")

    failed, in_a_row = [], 0
    for offset in range(days):
        day = args.first_day + timedelta(days=offset)
        if (args.output / f"service_date={day}" / "trips.json.gz").exists():
            print(day, "already here, skipped")
            continue
        try:
            text, count = download(day)
        except Exception as error:
            print(day, f"FAILED, {type(error).__name__}: {error}", flush=True)
            failed.append(str(day))
            in_a_row += 1
            if in_a_row == MAX_FAILED_IN_A_ROW:
                print("Stopped:", in_a_row, "days failed one after the other")
                break
        else:
            in_a_row = 0
            target = write(text, day, args.output)
            print(day, count, "trips", target.stat().st_size, "bytes", flush=True)
        time.sleep(PAUSE_SECONDS)
    if failed:
        raise SystemExit(f"Days not downloaded: {', '.join(failed)}. Run the same command again.")


if __name__ == "__main__":
    main()
