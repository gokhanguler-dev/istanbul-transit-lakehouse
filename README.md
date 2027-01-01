# Istanbul Transit Lakehouse

How punctual are Istanbul's buses? This project turns the open trip archive of IETT, the city's
bus operator, into a tested star schema on Databricks and into reports a passenger can understand.

![Architecture](docs/architecture.svg)

## Status (1 January 2027)

| Part | State |
|---|---|
| Trip archive: Bronze, Silver, Gold | Working, 729 days loaded (1 January 2025 - 30 December 2026, 37,282,447 trips) |
| History of lines and stops (SCD2) | Working |
| Safe, incremental daily loads | Working, started by hand with one command |
| Older history, 2022-2024 | Planned |
| Dashboard in Databricks | Draft, not published |
| Live vehicle positions, public dashboard and map | Planned; a collector exists but is not running |

## What two years show

| Month | Trips 2025 | Trips 2026 | Late 2025 | Late 2026 | Cancelled 2025 | Cancelled 2026 |
|---|---:|---:|---:|---:|---:|---:|
| January | 1,601,822 | 1,593,559 | 7.0% | 8.0% | 4.4% | 5.0% |
| February | 1,453,159 | 1,445,992 | 9.5% | 10.3% | 6.3% | 4.4% |
| March | 1,598,656 | 1,570,020 | 9.5% | 8.7% | 5.7% | 4.1% |
| April | 1,530,557 | 1,551,739 | 8.2% | 8.7% | 4.7% | 4.0% |
| May | 1,618,436 | 1,536,229 | 9.4% | 8.2% | 6.5% | 4.8% |
| June | 1,531,695 | 1,557,130 | 5.8% | 6.6% | 5.6% | 4.5% |
| July | 1,554,684 | 1,524,092 | 5.2% | 4.2% | 5.5% | 4.0% |
| August | 1,539,888 | 1,510,178 | 4.5% | 3.8% | 5.0% | 4.0% |
| September | 1,558,792 | 1,521,831 | 9.2% | 8.3% | 4.9% | 4.1% |
| October | 1,631,990 | 1,590,347 | 11.6% | 9.7% | 4.8% | 4.4% |
| November | 1,559,304 | 1,526,396 | 10.7% | 10.4% | 4.6% | 3.9% |
| December | 1,634,651 | 1,541,300 | 11.8% | 10.7% | 4.2% | 4.1% |
| **Year** | **18,813,634** | **18,468,813** | **8.6%** | **8.1%** | **5.2%** | **4.3%** |

December 2026 ends on the 30th. "Trips" are planned trips. In 2025, 89.6% of them have a usable
departure time and 4.8% of those left early; in 2026 it was 91.5% and 4.2%.

- **Summer is far more punctual, in both years.** In August 4.5% (2025) and 3.8% (2026) of the
  departures were late, in December 11.8% and 10.7%. Fewer cars during the school holidays may explain
  it, but we have not tested that.
- **The evening is the hardest time.** Between 19:00 and 19:59, 19.0% of the departures were late in
  2025 and 18.0% in 2026. In the morning the highest values were 10.6% and 11.1%, between 09:00 and
  09:59.
- **Sunday was the most punctual day** in both years: 5.4% and 5.0% late. No other day was below 7.8%.
- **One day stands out: 22 May 2025.** 25.6% of the planned trips were cancelled, between 05:00 and
  11:59 more than 40%. That morning private operators
  [stopped their buses over unpaid fees](https://medyascope.tv/2025/05/22/ozel-halk-otobusleri-neden-kontak-kapatti/)
  (news in Turkish). It also supports our reading of the code for "cancelled".
- **Six days have no late percentage.** On 19 February, 1 May and 22 May 2025 and on 19 January, 1 May
  and 14 October 2026 fewer than 80% of the departures are usable. These are also the days with the
  most cancellations: 13.5% or more of the planned trips.
- **Accidents showed no visible effect, rain perhaps does.** We compared a part of the trips with
  accidents and with rainfall. Read [what we tested](docs/findings.md), also where we found nothing.

"Late" means the bus left its first stop more than 5 minutes after its first planned time; "early"
means more than 1 minute before it. Both are shares of the usable departures. "Cancelled" is a share
of all planned trips and is our reading of a status code that IETT does not explain. The exact rules
are in the [data model](docs/data-model.md#reports). Two years are still too few
to call any of this a trend.

## Points of interest

- **Checks before writing.** A day that looks incomplete is held back and the other days are loaded,
  so a bad download cannot replace good data.
- **Changes at the source.** Every new day is downloaded again a few times in the following two
  months. If IETT changed it, the day is loaded again in all layers.
- **Incremental and repeatable.** A load log records which days each layer has finished. Running
  the job again changes nothing. A run that stopped halfway or failed a check is repeated; this
  was tested by stopping each layer on purpose. The reports show only finished days.
- **SCD2.** Every trip points to the version of the line that was valid on that day. Late and
  corrected lists give the same history as lists that arrive in order.
- **Honest gaps.** When fewer than 80% of departures are usable, the report says "no information"
  instead of showing a route as punctual.
- **Independent test numbers.** The totals of the first week were calculated from the raw files
  outside Databricks and are compared with the tables when those same files are loaded. IETT has
  changed a few trips of that week since then; the check is skipped for changed files. For all 729
  days, the trips, their ids and the status codes were also compared with the raw files once, with no
  difference.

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
