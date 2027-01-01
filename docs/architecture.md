# Architecture

![Architecture](architecture.svg)

## Working today

| Part | Task | Why |
|---|---|---|
| `src/sync.py` | One command: download, compare older days with the source again, upload, run the job | Started by hand |
| Download scripts | Fetch the trip archive day by day, check it and store it unchanged | Raw files make every later step repeatable |
| Landing volume | Keeps the raw files in Databricks | Bronze can be rebuilt at any time |
| Bronze | Loads files into tables without changing values | One place to compare with the source |
| Silver | Types, Istanbul local time, corrected line codes, marks for doubtful values | Clean data, no trip deleted |
| Gold | Star schema with SCD2 and report views | Simple questions, simple queries |
| Databricks job | Runs Bronze, Silver and Gold in order; stops at the first error | Started by hand, the schedule is paused |

Downloading and uploading happen on a computer in Turkey, outside the Databricks job.

## Decisions

- **Batch first.** Finished days are a better base for a model than a live stream.
- **No partitions.** One day is about 1.5 MB. The large tables use `CLUSTER BY` on the service
  date; partitions would create thousands of small files.
- **Whole days are replaced** (`replaceWhere`), because the source always sends a complete day.
  `MERGE` is used where rows really have to be matched: SCD2, vehicles and the load log.
- **No extra tools without a need.** There is no message broker and no object store of our own.

## Planned

1. Older history, 2022-2024, in steps. Estimate for the whole history: about 6 GB in all tables.
2. Live positions of about 7,000 vehicles. The service gives no history, so positions must be
   collected; one request per minute gives up to 10 million rows a day.
3. A public dashboard and a live map.
4. Azure: ADLS Gen2 for raw files and Azure Databricks for processing.

## Limits

- Databricks Free Edition has a daily quota that is not published. When it is used up, compute
  stops for the rest of the day.
- A test from a server in France could not reach the IETT service, while a connection in Turkey
  could. Cloud regions must be tested before the collector moves there.
