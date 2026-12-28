# Istanbul Transit Lakehouse

How punctual are Istanbul's buses? This project turns the open trip archive of IETT, the city's
bus operator, into a tested star schema on Databricks and into reports a passenger can understand.

![Architecture](docs/architecture.svg)

## Status (27 December 2026)

| Part | State |
|---|---|
| Trip archive: Bronze, Silver, Gold | Working, 25 days loaded (1-25 December 2026, 1,293,760 trips) |
| History of lines and stops (SCD2) | Working |
| Safe, incremental daily loads | Working, started by hand |
| Full history since 2022 | Planned |
| Dashboard in Databricks | Draft, not published |
| Live vehicle positions, public dashboard and map | Planned; a collector exists but is not running |

## What one week shows

| Day | Planned trips | Usable departures | Late |
|---|---:|---:|---:|
| Sat 19 Dec | 45,160 | 92.0% | 10.5% |
| Sun 20 Dec | 39,212 | 92.0% | 7.4% |
| Mon 21 Dec | 54,869 | 91.9% | 9.4% |
| Tue 22 Dec | 54,821 | 91.4% | 12.3% |
| Wed 23 Dec | 54,507 | 92.9% | 8.1% |
| Thu 24 Dec | 55,001 | 91.9% | 9.7% |
| Fri 25 Dec | 54,961 | 91.8% | 14.6% |

"Late" means the bus left more than 5 minutes after its first planned time. One week is too short
for general conclusions.

## Points of interest

- **Checks before writing.** A day that looks incomplete is rejected and nothing is written, so a
  bad download cannot replace good data.
- **Incremental and repeatable.** A load log records which days each layer has finished. Running
  the job again changes nothing. A run that stopped halfway or failed a check is repeated; this
  was tested by stopping each layer on purpose.
- **SCD2.** Every trip points to the version of the line that was valid on that day. Late and
  corrected lists give the same history as lists that arrive in order.
- **Honest gaps.** When fewer than 80% of departures are usable, the report says "no information"
  instead of showing a route as punctual.
- **Independent test numbers.** The totals of the first week were calculated from the raw files
  outside Databricks and are compared with the tables.

## Repository

| Folder | Content |
|---|---|
| `notebooks/` | Databricks notebooks: common functions, Bronze, Silver, Gold, example questions |
| `jobs/` | Definition of the Databricks job (its schedule is paused) |
| `dashboards/` | Databricks dashboard: all lines, and one line in detail (draft) |
| `src/collector/` | Download scripts, plain Python without extra packages |
| `tests/` | Unit tests of the scripts |
| `docs/` | [Data model](docs/data-model.md) and [architecture](docs/architecture.md) |

Raw data is not part of the repository.

## Run it

Python 3.10 or newer and a Databricks workspace with Unity Catalog are needed.

```bash
python3 -m unittest discover -s tests
python3 src/collector/trip_archive.py 2026-12-19 2026-12-25
```

1. Import the notebooks into one workspace folder. They use the schema
   `workspace.istanbul_transit`; change it in `00_common.py` and in the `%sql` cells if needed.
2. Run `00_common` once. It creates the schema and the volume `landing`.
3. Upload the content of `data/raw/trip_archive`, `line`, `stop` and `line_stop` to folders with
   the same names in the volume. The three lists come from the services named in the
   [data model](docs/data-model.md#sources); there is no download script for them yet.
4. Run `01_bronze`, `02_silver` and `03_gold` in this order, or create the job from `jobs/` after
   replacing `NOTEBOOK_FOLDER`.

The fixed test numbers belong to the week and the lists above. With other data, remove them from
the check cells.

## Data source

Contains data of [Istanbul Metropolitan Municipality (IBB) Open Data Portal](https://data.ibb.gov.tr/)
and IETT, used under the [IBB Open Data Licence](https://data.ibb.gov.tr/license). This is an
independent project; it is not connected to IBB or IETT.
