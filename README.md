# Istanbul Transit Lakehouse

How punctual are Istanbul's buses? This project turns the open trip archive of IETT, the city's
bus operator, into a tested star schema on Databricks and into reports a passenger can understand.

![Architecture](docs/architecture.svg)

## Status (28 December 2026)

| Part | State |
|---|---|
| Trip archive: Bronze, Silver, Gold | Working, 359 days loaded (1 January - 25 December 2026, 18,221,273 trips) |
| History of lines and stops (SCD2) | Working |
| Safe, incremental daily loads | Working, started by hand with one command |
| Older history, 2022-2025 | Planned |
| Dashboard in Databricks | Draft, not published |
| Live vehicle positions, public dashboard and map | Planned; a collector exists but is not running |

## What 2026 shows

| Month | Planned trips | Usable departures | Late | Early | Cancelled |
|---|---:|---:|---:|---:|---:|
| January | 1,593,559 | 91.2% | 8.0% | 4.1% | 5.0% |
| February | 1,445,992 | 91.1% | 10.3% | 4.1% | 4.4% |
| March | 1,570,020 | 91.7% | 8.7% | 4.4% | 4.1% |
| April | 1,551,739 | 91.9% | 8.7% | 4.3% | 4.0% |
| May | 1,536,229 | 91.2% | 8.2% | 4.1% | 4.8% |
| June | 1,557,130 | 91.1% | 6.6% | 4.3% | 4.5% |
| July | 1,524,092 | 92.0% | 4.2% | 4.8% | 4.0% |
| August | 1,510,178 | 91.8% | 3.8% | 4.5% | 4.0% |
| September | 1,521,831 | 91.7% | 8.3% | 3.9% | 4.1% |
| October | 1,590,347 | 91.3% | 9.7% | 4.0% | 4.4% |
| November | 1,526,396 | 91.5% | 10.4% | 3.8% | 3.9% |
| 1-25 December | 1,293,760 | 91.6% | 10.7% | 3.9% | 4.1% |
| **All 359 days** | **18,221,273** | **91.5%** | **8.1%** | **4.2%** | **4.3%** |

- **Summer is far more punctual.** In August 3.8% of the departures were late, in December 10.7%.
  Fewer cars during the school holidays may explain it, but we have not tested that.
- **The evening is the hardest time.** Between 19:00 and 19:59, 17.9% of the departures were late.
  In the morning the highest value was 11.1%, between 09:00 and 09:59.
- **Sunday was the most punctual day** (5.0% late). Tuesday and Wednesday were the least punctual
  (both 9.1%).
- **Three days stand out.** On 19 January 15.9% of the planned trips were cancelled, on 14 October
  13.9% and on 1 May 13.5%; the average is 4.3%. Fewer than 80% of the departures of these days are
  usable, so by our own rule we give no late percentage for them.
- **Accidents showed no visible effect, rain perhaps does.** We compared a part of the trips with
  accidents and with rainfall. Read [what we tested](docs/findings.md), also where we found nothing.

"Late" means the bus left its first stop more than 5 minutes after its first planned time; "early"
means more than 1 minute before it. Both are shares of the usable departures. "Cancelled" is a share
of all planned trips and is our reading of a status code that IETT does not explain. The exact rules
are in the [data model](docs/data-model.md#reports). One year cannot show whether the summer pattern
returns every year.

## Points of interest

- **Checks before writing.** A day that looks incomplete is held back and the other days are loaded,
  so a bad download cannot replace good data.
- **Changes at the source.** Every day is downloaded again a few times in the following two months. If
  IETT changed it, the day is loaded again in all layers.
- **Incremental and repeatable.** A load log records which days each layer has finished. Running
  the job again changes nothing. A run that stopped halfway or failed a check is repeated; this
  was tested by stopping each layer on purpose. The reports show only finished days.
- **SCD2.** Every trip points to the version of the line that was valid on that day. Late and
  corrected lists give the same history as lists that arrive in order.
- **Honest gaps.** When fewer than 80% of departures are usable, the report says "no information"
  instead of showing a route as punctual.
- **Independent test numbers.** The totals of the first week were calculated from the raw files
  outside Databricks and are compared with the tables when those same files are loaded. IETT has
  changed six trips of that week since then; the check is skipped for changed files. For the first 359 days,
  the numbers of trips and cancellations were also compared with the raw files once.

## Repository

| Folder | Content |
|---|---|
| `notebooks/` | Databricks notebooks: common functions, Bronze, Silver, Gold, example questions |
| `jobs/` | Definition of the Databricks job (its schedule is paused) |
| `dashboards/` | Databricks dashboard: all lines, and one line in detail (draft) |
| `src/sync.py` | One command: download, upload, run the job |
| `src/collector/` | Download scripts, plain Python without extra packages |
| `tests/` | Unit tests of the scripts |
| `docs/` | [Data model](docs/data-model.md), [architecture](docs/architecture.md) and [what we tested](docs/findings.md) |

Raw data is not part of the repository.

## Run it

Python 3.10 or newer and a Databricks workspace with Unity Catalog are needed.

```bash
python3 -m unittest discover -s tests
python3 src/collector/trip_archive.py 2026-12-19 2026-12-25
python3 src/collector/line_stop_lists.py
python3 src/collector/route_patterns.py
```

1. Import the notebooks into one workspace folder. They use the schema
   `workspace.istanbul_transit`; change it in `00_common.py` and in the `%sql` cells if needed.
2. Run `00_common` once. It creates the schema and the volume `landing`.
3. Upload the content of `data/raw/trip_archive`, `line`, `stop`, `line_stop` and `gtfs` to folders with
   the same names in the volume. `line_stop` (the stop order of three sample lines) has no
   download script yet; it comes from `DurakDetay_GYY`, see the
   [data model](docs/data-model.md#sources).
4. Run `01_bronze`, `02_silver` and `03_gold` in this order, or create the job from `jobs/` after
   replacing `NOTEBOOK_FOLDER`.

After that, one command brings everything up to date. It needs the
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/), signed in, and the job from `jobs/`:

```bash
python3 src/sync.py --dry-run
python3 src/sync.py
```

It downloads the missing days of the last month and the lists of today, uploads new files, and runs
the job if there is something new. Older days are loaded with `trip_archive.py`; the next sync
uploads them. The lists should be downloaded every day, because the source keeps no old copies.

The fixed test numbers belong to the week and the lists above. With other data, remove them from
the check cells.

## Data source

Contains data of [Istanbul Metropolitan Municipality (IBB) Open Data Portal](https://data.ibb.gov.tr/)
and IETT, used under the [IBB Open Data Licence](https://data.ibb.gov.tr/license). This is an
independent project; it is not connected to IBB or IETT.
