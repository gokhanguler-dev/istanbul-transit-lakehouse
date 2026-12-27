"""Collect IETT vehicle positions once a minute into compressed raw files.

Each successful poll becomes one gzip JSON file:
    data/raw/vehicle_position/date=YYYY-MM-DD/hour=HH/<UTC timestamp>.json.gz

Partitions and timestamps are UTC. Licence plates are dropped before anything
is written. The source sends only a time of day ("Saat", Istanbul time), so
fetched_at is needed to work out the date later.
"""

import argparse
import fcntl
import gzip
import json
import logging
import logging.handlers
import os
import shutil
import signal
import threading
import time
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

URL = "https://api.ibb.gov.tr/iett/FiloDurum/SeferGerceklesme.asmx"
METHOD = "GetFiloAracKonum_json"
NAMESPACE = "http://tempuri.org/"
ENVELOPE = (
    '<?xml version="1.0" encoding="utf-8"?>'
    '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
    f'<soap:Body><{METHOD} xmlns="{NAMESPACE}"/></soap:Body></soap:Envelope>'
).encode()

# An allow-list: a new personal field in the source can never reach the disk.
KEPT_FIELDS = ("Operator", "Garaj", "KapiNo", "Saat", "Boylam", "Enlem", "Hiz")

INTERVAL_SECONDS = 60
MAX_BACKOFF_SECONDS = 900
TIMEOUT_SECONDS = 30
MAX_RESPONSE_BYTES = 20_000_000
MIN_FREE_BYTES = 20 * 10**9

log = logging.getLogger("fleet_positions")


def fetch() -> bytes:
    request = urllib.request.Request(
        URL,
        data=ENVELOPE,
        headers={
            "Content-Type": "text/xml; charset=utf-8",
            "SOAPAction": f'"{NAMESPACE}{METHOD}"',
            "User-Agent": "transit-position-collector/0.1",
        },
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        body = response.read(MAX_RESPONSE_BYTES + 1)
    if len(body) > MAX_RESPONSE_BYTES:
        raise ValueError("response is larger than expected")
    return body


def parse(body: bytes) -> list[dict]:
    """Return the vehicles in a SOAP response, without licence plates."""
    if b"<!DOCTYPE" in body:
        raise ValueError("unexpected DOCTYPE in response")
    result = ET.fromstring(body).find(f".//{{{NAMESPACE}}}{METHOD}Result")
    if result is None or not result.text:
        raise ValueError("response has no result element")
    vehicles = json.loads(result.text)
    if not isinstance(vehicles, list) or not vehicles:
        raise ValueError("response has no vehicles")
    if "KapiNo" not in vehicles[0] or "Saat" not in vehicles[0]:
        raise ValueError("vehicle fields have changed")
    return [{field: v.get(field) for field in KEPT_FIELDS} for v in vehicles]


def write(vehicles: list[dict], fetched_at: datetime, root: Path) -> Path:
    """Write one snapshot atomically, so readers never see a partial file."""
    folder = root / f"date={fetched_at:%Y-%m-%d}" / f"hour={fetched_at:%H}"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{fetched_at:%Y%m%dT%H%M%SZ}.json.gz"
    snapshot = {
        "source": METHOD,
        "fetched_at": fetched_at.isoformat(timespec="milliseconds"),
        "vehicle_count": len(vehicles),
        "vehicles": vehicles,
    }
    data = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
    partial = target.with_name(f".{target.name}.part")
    partial.write_bytes(gzip.compress(data.encode(), compresslevel=6))
    os.replace(partial, target)
    return target


def collect_once(root: Path) -> Path:
    if shutil.disk_usage(root).free < MIN_FREE_BYTES:
        raise OSError("free disk space is below the safety limit")
    started = time.monotonic()
    fetched_at = datetime.now(timezone.utc)
    vehicles = parse(fetch())
    target = write(vehicles, fetched_at, root)
    log.info(
        "saved vehicles=%d bytes=%d seconds=%.1f file=%s",
        len(vehicles), target.stat().st_size,
        time.monotonic() - started, target.name,
    )
    return target


def next_delay(failures: int, elapsed: float) -> float:
    """One minute between starts; after repeated failures, wait longer."""
    if failures < 2:
        return max(0.0, INTERVAL_SECONDS - elapsed)
    return float(min(INTERVAL_SECONDS * 2 ** (failures - 1), MAX_BACKOFF_SECONDS))


def run(root: Path, stop: threading.Event) -> None:
    failures = 0
    while not stop.is_set():
        started = time.monotonic()
        try:
            collect_once(root)
            failures = 0
        except Exception as error:  # keep collecting whatever goes wrong
            failures += 1
            log.warning("failed count=%d error=%s: %s",
                        failures, type(error).__name__, error)
        stop.wait(next_delay(failures, time.monotonic() - started))


def main() -> None:
    project = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=project / "data")
    parser.add_argument("--once", action="store_true", help="poll once and exit")
    args = parser.parse_args()

    root = args.data_dir / "raw" / "vehicle_position"
    logs = args.data_dir / "logs"
    root.mkdir(parents=True, exist_ok=True)
    logs.mkdir(parents=True, exist_ok=True)

    logging.Formatter.converter = time.gmtime
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)sZ %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        handlers=[
            logging.StreamHandler(),
            logging.handlers.RotatingFileHandler(
                logs / "fleet_positions.log", maxBytes=5_000_000, backupCount=3
            ),
        ],
    )

    with open(logs / "fleet_positions.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("another collector is already running")
        if args.once:
            collect_once(root)
            return
        stop = threading.Event()
        for name in (signal.SIGINT, signal.SIGTERM):
            signal.signal(name, lambda *_: stop.set())
        log.info("started")
        run(root, stop)
        log.info("stopped")


if __name__ == "__main__":
    main()
