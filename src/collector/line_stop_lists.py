"""Download today's lists of all IETT lines and all stops.

    data/raw/line/date=YYYY-MM-DD/<UTC time>.json.gz
    data/raw/stop/date=YYYY-MM-DD/<UTC time>.json.gz

The source gives only the current lists. Their history (SCD2) can only be built
from copies of different days, so a day without a download is lost for good.
The JSON text is stored exactly as the source sent it. A list that is already
here for today (Istanbul date) is skipped; --again downloads it once more, and
the newest file of a day counts.

    python3 src/collector/line_stop_lists.py
"""

import argparse
import gzip
import json
import os
import time
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

try:
    from collector.trip_archive import RETRY_WAITS, is_temporary
except ImportError:  # started as a script
    from trip_archive import RETRY_WAITS, is_temporary

URL = "https://api.ibb.gov.tr/iett/UlasimAnaVeri/HatDurakGuzergah.asmx"
NAMESPACE = "http://tempuri.org/"
ISTANBUL = timezone(timedelta(hours=3))  # no daylight saving time since 2016

TIMEOUT_SECONDS = 90
MAX_RESPONSE_BYTES = 50_000_000
MIN_SHARE_OF_LAST_LIST = 0.9  # the same limit as in Bronze and Gold


class Source(NamedTuple):
    method: str
    parameter: str  # sent empty, which means "all"
    fields: frozenset  # fields that Silver needs
    code: str


SOURCES = {
    "line": Source(
        "GetHat_json",
        "HatKodu",
        frozenset({"SHATKODU", "SHATADI", "TARIFE", "HAT_UZUNLUGU", "SEFER_SURESI"}),
        "SHATKODU",
    ),
    "stop": Source(
        "GetDurak_json",
        "DurakKodu",
        frozenset({"SDURAKKODU", "SDURAKADI", "KOORDINAT", "ILCEADI", "SYON", "DURAK_TIPI"}),
        "SDURAKKODU",
    ),
}


def fetch(source: Source) -> bytes:
    envelope = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body>'
        f'<{source.method} xmlns="{NAMESPACE}"><{source.parameter}></{source.parameter}></{source.method}>'
        "</soap:Body></soap:Envelope>"
    )
    request = urllib.request.Request(
        URL,
        data=envelope.encode(),
        headers={
            "Content-Type": "text/xml; charset=utf-8",
            "SOAPAction": f'"{NAMESPACE}{source.method}"',
            "User-Agent": "transit-list-loader/0.1",
        },
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        body = response.read(MAX_RESPONSE_BYTES + 1)
    if len(body) > MAX_RESPONSE_BYTES:
        raise ValueError("response is larger than expected")
    return body


def parse(body: bytes, source: Source, last_count: int = 0) -> tuple[str, int]:
    """Return the JSON text and its number of rows, after basic checks."""
    if b"<!DOCTYPE" in body:
        raise ValueError("unexpected DOCTYPE in response")
    result = ET.fromstring(body).find(f".//{{{NAMESPACE}}}{source.method}Result")
    if result is None or not result.text:
        raise ValueError("response has no result element")
    rows = json.loads(result.text)
    if not isinstance(rows, list) or not rows:
        raise ValueError("response has no rows")
    # Bronze reads fixed names, so a renamed field would silently become empty there.
    missing = source.fields - set().union(*rows)
    if missing:
        raise ValueError(f"fields are missing: {sorted(missing)}")
    codes = {row.get(source.code) for row in rows}
    if len(codes) != len(rows) or codes & {None, ""}:
        raise ValueError(f"{source.code} is empty or repeated")
    if len(rows) < MIN_SHARE_OF_LAST_LIST * last_count:
        raise ValueError(f"only {len(rows)} rows, the last list has {last_count}")
    return result.text, len(rows)


def download(source: Source, last_count: int = 0) -> tuple[str, int]:
    """Fetch and check one list; try again, with longer waits, after a temporary error."""
    for wait in (*RETRY_WAITS, None):
        try:
            return parse(fetch(source), source, last_count)
        except Exception as error:
            if wait is None or not is_temporary(error):
                raise
            print(source.method, f"{type(error).__name__}: trying again in {wait} seconds", flush=True)
            time.sleep(wait)


def copies(folder: Path) -> list[Path]:
    """All downloaded files of one list, oldest first (also the first ones, without gzip)."""
    return sorted([*folder.glob("date=*/*.json"), *folder.glob("date=*/*.json.gz")])


def read(path: Path) -> list[dict]:
    data = path.read_bytes()
    return json.loads(gzip.decompress(data) if path.suffix == ".gz" else data)


def write(text: str, now: datetime, folder: Path) -> Path:
    """Write one list atomically, so readers never see a partial file."""
    day = folder / f"date={now.astimezone(ISTANBUL):%Y-%m-%d}"
    day.mkdir(parents=True, exist_ok=True)
    target = day / f"{now.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}.json.gz"
    temporary = target.with_suffix(".tmp")
    temporary.write_bytes(gzip.compress(text.encode()))
    os.replace(temporary, target)
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--again", action="store_true", help="download also if today's list is here")
    parser.add_argument("--output", type=Path, default=Path("data/raw"))
    args = parser.parse_args()

    failed = []
    for name, source in SOURCES.items():
        now = datetime.now(timezone.utc)
        earlier = copies(args.output / name)
        today = f"date={now.astimezone(ISTANBUL):%Y-%m-%d}"
        if not args.again and any(path.parent.name == today for path in earlier):
            print(name, today, "already here, skipped")
            continue
        try:
            text, count = download(source, len(read(earlier[-1])) if earlier else 0)
        except Exception as error:
            print(name, f"FAILED, {type(error).__name__}: {error}", flush=True)
            failed.append(name)
        else:
            target = write(text, now, args.output / name)
            print(name, count, "rows", target, target.stat().st_size, "bytes", flush=True)
    if failed:
        raise SystemExit(f"Lists not downloaded: {', '.join(failed)}. Run the same command again.")


if __name__ == "__main__":
    main()
