# Data model

## Questions

1. Which lines leave late, and at which hours?
2. How often does a bus leave early, or is its planned time changed?
3. For which lines is there not enough information to answer?

## Sources

All services are SOAP services under `https://api.ibb.gov.tr/iett/` and need no key.

| Service | Content | History |
|---|---|---|
| `GetIettArsivGorev_json` | Planned and actual trips of one day | Tested days go back to 2022 |
| `GetHat_json` | Lines: code, name, tariff, length, duration | Only the current list |
| `GetDurak_json` | Stops: name, district, position | Only the current list |
| `DurakDetay_GYY` | Order of the stops of one line | Only the current state |
| `GetFiloAracKonum_json` | Vehicle positions (planned; number plates are never stored) | None |

The stops of every route pattern come from the
[IETT GTFS data](https://data.ibb.gov.tr/dataset/8540e256-6df5-4719-85bc-e64e91508ede) of the open
data portal, version of 17 March 2026. It covers about 95% of the trips of 2025 and 96% of those of 2026; patterns that
started later are missing. It has planned times only for the first and the last stop of a trip.

The data covers IETT buses, private public buses and the metrobus. Metro, Marmaray and ferries
are not included.

## Star schema

```mermaid
erDiagram
  dim_route_history ||--o{ fact_trip : route_key
  dim_vehicle ||--o{ fact_trip : vehicle_key
  dim_date ||--o{ fact_trip : service_date_key
  dim_trip_status ||--o{ fact_trip : status_key
  dim_route_pattern ||--o{ fact_trip : route_pattern_code
  dim_route_pattern ||--o{ bridge_pattern_stop : pattern_key
  dim_stop_history ||--o{ bridge_pattern_stop : stop_key
```

| Table | One row is |
|---|---|
| `fact_trip` | one planned trip |
| `dim_route_history`, `dim_stop_history` | one version of a line or a stop (SCD2) |
| `dim_route`, `dim_stop` (views) | a line or a stop as it is now |
| `dim_route_change` | one line that ended before our first list, and its replacement if there is one |
| `dim_vehicle` | one bus, by its door number |
| `dim_date`, `dim_trip_status` | one day, one status code |
| `dim_route_pattern` | one route pattern: a line, a direction and a variant, with its first and last stop |
| `bridge_pattern_stop` | one stop of a route pattern, in order |

Dimensions that a fact table uses have a row with key `-1` for "unknown", so no trip is lost in a
join.

### `fact_trip`

| Column | Source field | Rule |
|---|---|---|
| `trip_id` | `NGOREVID` | Unique in all loaded days |
| `service_date_key` | `NKAYITGUNU` | The day IETT books the trip on; a trip after midnight can belong to the day before |
| `route_key` | `SHATKODU` | Version of the line that was valid on the service day |
| `route_code` | `SHATKODU` | Kept in the fact, so a line that is in no list still has its code |
| `vehicle_key` | `SKAPINUMARA` | `-1` if empty |
| `status_key` | `SGOREVDURUM` | The meanings are our reading of the data |
| `route_pattern_code`, `direction` | `SGUZERGAHKODU` | Direction is G (outbound) or D (return) |
| `first_planned_start_at` | `DTPLANLANANBASLANGICZAMANI` | |
| `rescheduled_start_at` | `DTDUZENLENENBASLANGICZAMANI` | |
| `actual_start_at`, `actual_end_at` | `DTBASLAMAZAMANI`, `DTBITISZAMANI` | The date `2001-01-01` means "no information" |
| `start_delay_seconds` | calculated | Actual start minus first plan |
| `delay_vs_rescheduled_seconds` | calculated | Actual start minus rescheduled time |
| `has_doubtful_start` | calculated | More than 30 minutes early or 2 hours late |
| `has_doubtful_duration` | calculated | Zero, negative or more than 5 hours |

## Reports

`report_route_daily` has one row for a line and direction on one day; `report_route_hourly` also
splits by planned hour.

| Indicator | Rule |
|---|---|
| Late | Left more than 5 minutes after the first plan |
| Early | Left more than 1 minute before the first plan |
| Rescheduled | First plan and rescheduled time differ; share of all planned trips |
| Cancelled | Status code `I`; share of all planned trips |
| Coverage | Share of planned trips with a usable departure time |

Late and early percentages are empty when coverage is below 80%. The limits for early, coverage
and doubtful values are our own assumptions.

The meaning of code `I` is an assumption too, because IETT does not explain the codes. What speaks
for "cancelled": 99% of these trips have no departure time, and the share is highest in the evening
peak. It was 5.2% of the planned trips in 2025 and 4.3% in 2026.

## What we found in the data

| Finding | What we do |
|---|---|
| The archive writes the letter Ş as S (`130S` for `130Ş`) | The right code comes from the list of lines: 609,457 trips in the 729 loaded days |
| About 9.5% of the trips have no usable departure time, more often in the evening | Shown as coverage, never counted as punctual |
| The first plan and the rescheduled time can differ | Both are kept; delay is measured against the first plan |
| 79 codes (635,012 trips, 1.7%) are in no list. 17 of them (366,853 trips) ended in the change of August 2026: 11 lines were withdrawn and 6 were replaced by `SM15`-`SM19` | They keep their own code. The 17 get their name and a note from `dim_route_change`, which is written by hand from news reports; the others have the name "Unknown" |
| Status code `A` is rare (1,310 trips) | Its meaning is not known |

## History of lines and stops (SCD2)

The source gives only the current list, so the history is built by comparing the downloaded lists.

| In the new list | What happens |
|---|---|
| Same as before | Nothing |
| Something changed | The old version is closed and a new one is opened |
| New code | A first version is opened |
| Code is missing | The version is closed and marked `is_deleted`; no row is removed |
| Code came back | A new version is opened |

- `load_log` remembers the content of every list that was used, so only new lists are compared.
- If a list arrives late, or a day gets a corrected list, the history first goes back to the day
  before it; then all lists from that day on are compared again. The order in which the lists
  arrive does not change the result.
- `route_key` is a hash of the code and `valid_from`; `valid_to` is exclusive.
- If no version was valid on the day of a trip, the one before it is used, or else the first one.
- When a newer list changes the version of days that are already loaded, only those days are
  written again.
- The first list is from 27 December 2026, and its versions start on 1900-01-01. For older trips
  the name and length of a line are therefore an assumption.

## Loading

- **Which days are loaded?** Days that are not in Bronze yet, and days whose file is newer than the
  last load. `src/sync.py` downloads every day again after 2, 3, 7, 14, 30, 45 and 60 days. If a trip has
  changed, the new file replaces ours (the old one is kept on the computer) and the day goes
  through all layers again.
- **Before Bronze is written,** each day is checked: required fields, trip ids that repeat or are
  on any other day, trips of other days, share of real start times, and number of trips. A reloaded
  day may not lose more than 5% of its trips. A day needs at least 65% of the trips that the same
  weekday has in the weeks around it; the lowest real value in 2025 and 2026 was 72%, on a holiday.
- **A day that fails is held back** and the other days are loaded. `sync.py` prints the reason and
  ends with an error, every time until the day is loaded. A day that was loaded before keeps its old
  data.
- **Before Silver and Gold are written,** each day must have exactly the trips Bronze has.
- **`load_log`** has one row for each day and layer, with the Bronze version it was built from. A
  day is processed when its version differs from the layer below. The version is emptied before a
  day is written, in that layer and in the layers above it, and filled in after the last check. So
  a run that stops halfway or fails a check is always repeated.
- **Reports show only finished days.** While a day is being replaced, or after a failed check, it is
  not in the report views.
- **Every GTFS version is kept in Silver.** The bridge uses the newest version that has the pattern.
  The stops of a pattern are therefore the latest known ones; if a pattern changes its way but keeps
  its code, older trips are shown with the new stops.
- **`report_load_status`** shows every calendar day until yesterday as `Loaded`, `Not finished` or
  `No data`. `Loaded, new file held back` means that the old data is still shown, because the newest
  file of that day failed a check.

## Open questions

- How late does IETT change a day? It does change old days a little: of six days that were downloaded
  again on 29 December 2026, one of 54,869 trips had changed on 21 December and five of 54,961 on
  25 December (status, rescheduled time or start time). The other four were the same. The ages at
  which `src/sync.py` compares a day again are our own choice until more results are known.
- How often do the lists of lines and stops change? Between the first two lists (27 and 28 December
  2026), 49 of 781 lines had a new planned duration, 22 of them also a new length. Of about 15,000
  stops, three left the list, one was new and five changed. More lists will show if this is typical.
