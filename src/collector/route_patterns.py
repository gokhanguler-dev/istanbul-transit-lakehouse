"""Download the GTFS files of IETT: which stops does each route pattern have, in which order?

    data/raw/gtfs/date=YYYY-MM-DD/{routes,trips,stops}.csv and stop_times.csv.gz

The date is the day on which the source last changed the stop times. The CSV files are kept
exactly as the source has them. stop_times comes as a ZIP file, which Spark cannot read, so it
is packed again as gzip; its content does not change. (The CSV version of stop_times on the same
page is cut off at the row limit of Excel.) A version that is already here is skipped.

    python3 src/collector/route_patterns.py

Source: IETT GTFS Data, Istanbul Metropolitan Municipality Open Data Portal.
"""

import argparse
import gzip
import io
import json
import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

DATASET = "https://data.ibb.gov.tr/api/3/action/package_show?id=8540e256-6df5-4719-85bc-e64e91508ede"
FILES = {("routes", "CSV"), ("trips", "CSV"), ("stops", "CSV"), ("stop_times", "ZIP")}
TIMEOUT_SECONDS = 90
MAX_BYTES = 100_000_000


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "transit-list-loader/0.1"})
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        body = response.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError("file is larger than expected")
    return body


def choose(resources: list[dict]) -> dict[str, dict]:
    """Return {name: resource} for the four files; stop if one is missing or there twice."""
    found = [r for r in resources if (r["name"], r["format"].upper()) in FILES]
    chosen = {r["name"]: r for r in found}
    if len(found) != len(FILES) or len(chosen) != len(FILES):
        raise ValueError(f"expected {len(FILES)} files, found {sorted(r['name'] for r in found)}")
    return chosen


def zip_to_gzip(body: bytes) -> bytes:
    """Pack the only file of a ZIP archive as gzip."""
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        (name,) = archive.namelist()
        packed = io.BytesIO()
        with archive.open(name) as source, gzip.GzipFile(fileobj=packed, mode="wb", mtime=0) as target:
            shutil.copyfileobj(source, target)
    return packed.getvalue()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", type=Path, default=Path("data/raw/gtfs"))
    args = parser.parse_args()

    resources = choose(json.loads(fetch(DATASET))["result"]["resources"])
    day = args.output / f"date={resources['stop_times']['last_modified'][:10]}"
    if day.exists():
        print(day, "already here, skipped")
        return
    args.output.mkdir(parents=True, exist_ok=True)
    # The folder gets its real name only when all files are complete.
    with tempfile.TemporaryDirectory(dir=args.output) as temporary:
        folder = Path(temporary) / day.name
        folder.mkdir()
        for name, resource in sorted(resources.items()):
            body = fetch(resource["url"])
            if resource["format"].upper() == "ZIP":
                target, body = folder / f"{name}.csv.gz", zip_to_gzip(body)
            else:
                target = folder / f"{name}.csv"
            target.write_bytes(body)
            print(target.name, len(body), "bytes", flush=True)
        folder.rename(day)
    print("Saved in", day)


if __name__ == "__main__":
    main()
