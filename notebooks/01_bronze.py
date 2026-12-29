# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze
# MAGIC
# MAGIC Loads the raw IETT files into Delta tables exactly as the source sent them.
# MAGIC Source column names and values are kept; cleaning and renaming happen in Silver.
# MAGIC
# MAGIC | Table | One row is |
# MAGIC |---|---|
# MAGIC | `bronze_trip_archive` | one planned trip |
# MAGIC | `bronze_line` | one bus line |
# MAGIC | `bronze_stop` | one stop |
# MAGIC | `bronze_line_stop` | one stop of a line, in order (three sample lines) |
# MAGIC | `bronze_gtfs_route` | one route pattern: a line, a direction and a variant |
# MAGIC | `bronze_gtfs_trip` | one planned trip of a pattern |
# MAGIC | `bronze_gtfs_stop` | one stop, with its number inside the GTFS files and its public code |
# MAGIC | `bronze_gtfs_stop_time` | one stop of one planned trip, in order |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Settings and the reader for small lists

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

FULL_LISTS = {"bronze_line", "bronze_stop"}     # every copy holds all lines or all stops


def check_list_size(raw, table):
    """Stop before writing if the newest copy is much shorter than the one before."""
    sizes = [r["count"] for r in raw.groupBy("source_file").count().orderBy("source_file").collect()]
    if len(sizes) > 1 and sizes[-1] < 0.9 * sizes[-2]:
        raise ValueError(f"NOTHING WAS WRITTEN. {table}: newest copy has {sizes[-1]} rows, before {sizes[-2]}")


def load_bronze(folder, columns, table):
    """Read every JSON file in a landing folder and replace the Bronze table.

    All downloaded copies are kept, each with its snapshot_date. Silver uses the newest one.
    """
    raw = (
        spark.read
        .schema(columns)              # fixed types: nothing is guessed
        .option("multiLine", True)    # each file is one JSON array
        .option("mode", "FAILFAST")   # stop on a broken file
        .json(f"{LANDING}/{folder}")
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )
    if "date" in raw.columns:         # comes from the folder name date=...
        raw = raw.withColumnRenamed("date", "snapshot_date")
    if table in FULL_LISTS:
        check_list_size(raw, table)
    (
        raw.write
        .mode("overwrite")            # safe to run again: no duplicates
        .option("overwriteSchema", True)
        .saveAsTable(f"{SCHEMA}.{table}")
    )
    print(table, spark.table(f"{SCHEMA}.{table}").count(), "rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Trip archive
# MAGIC
# MAGIC Only days that are not in the table yet are loaded. Each day is replaced as a whole, so the
# MAGIC notebook can run again without making duplicates. To load a day again, add it to `RELOAD_DAYS`.
# MAGIC
# MAGIC The table is clustered by day, not partitioned: one day is only about 1.5 MB, and thousands
# MAGIC of tiny partitions would make queries slower.
# MAGIC
# MAGIC Each day is checked **before** it is written. If one day looks wrong, nothing is written:
# MAGIC
# MAGIC - every trip has an id, line, route, status and planned time, and belongs to the day of its folder
# MAGIC - no trip id comes twice, or already exists on another day in the week before or after
# MAGIC - at least half of the trips have a real start time (normally about 93%)
# MAGIC - a reloaded day may not lose more than 5% of its trips
# MAGIC - a new day may not have less than half of a typical day (a Sunday has about 70%)
# MAGIC
# MAGIC The limits are our own assumption. If a small day is real, add it to `ACCEPT_SMALL_DAYS`.

# COMMAND ----------

RELOAD_DAYS = []        # for example ["2026-12-25"]
ACCEPT_SMALL_DAYS = []  # days that are really this small

TRIP_COLUMNS = """
    ID BIGINT, NARSIVGOREVID BIGINT, NGOREVID BIGINT, NKAYITGUNU INT,
    SHATKODU STRING, SGUZERGAHKODU STRING, SKAPINUMARA STRING, SGOREVDURUM STRING,
    DTPLANLANANBASLANGICZAMANI STRING, DTDUZENLENENBASLANGICZAMANI STRING,
    DTBASLAMAZAMANI STRING, DTBITISZAMANI STRING
"""
TRIPS = f"{SCHEMA}.bronze_trip_archive"
ARCHIVE = f"{LANDING}/trip_archive"

available = {f.name.strip("/").split("=")[1] for f in dbutils.fs.ls(ARCHIVE)}
loaded = {str(day) for day in read_log("bronze")}
days = sorted((available - loaded) | (available & set(RELOAD_DAYS)))
table_exists = spark.catalog.tableExists(TRIPS)
print("In the landing area:", len(available), "days. To load now:", days or "nothing")

# COMMAND ----------

REQUIRED = [
    "NGOREVID", "SHATKODU", "SGUZERGAHKODU", "SGOREVDURUM",
    "DTPLANLANANBASLANGICZAMANI", "DTDUZENLENENBASLANGICZAMANI",
]
# '/Date(milliseconds)/' from 2010 or later; 2001-01-01 means "no information"
REAL_START = r"try_cast(regexp_extract(DTBASLAMAZAMANI, '(-?[0-9]+)', 1) AS BIGINT) >= 1262304000000"


def check_new_days(new_trips, days):
    """Return {day: trips}; raise an error if any day looks wrong."""
    incomplete = " OR ".join(f"{c} IS NULL OR trim({c}) = ''" for c in REQUIRED)
    found = {
        str(r.service_date): r
        for r in new_trips.groupBy("service_date").agg(
            F.count("*").alias("trips"),
            F.countDistinct("NGOREVID").alias("unique_trips"),
            F.expr(f"count_if({incomplete})").alias("incomplete"),
            F.expr("count_if(NOT NKAYITGUNU <=> int(date_format(service_date, 'yyyyMMdd')))").alias("wrong_day"),
            F.expr(f"count_if({REAL_START})").alias("with_start"),
        ).collect()
    }
    before, on_other_days = {}, 0
    if table_exists:
        table = spark.table(TRIPS)
        is_reloaded = F.col("service_date").isin([datetime.fromisoformat(d).date() for d in days])
        before = {
            str(r.service_date): r["count"]
            for r in table.where(is_reloaded).groupBy("service_date").count().collect()
        }
        first = datetime.fromisoformat(days[0]).date() - timedelta(days=7)
        last = datetime.fromisoformat(days[-1]).date() + timedelta(days=7)
        on_other_days = (
            table.where(F.col("service_date").between(first, last) & ~is_reloaded)
            .join(new_trips.select("NGOREVID"), "NGOREVID", "left_semi")
            .count()
        )
    known_sizes = [trips for trips, _ in read_log("bronze").values()]
    typical = median(known_sizes) if known_sizes else 0

    problems = [f"{on_other_days} trips already exist on another day"] if on_other_days else []
    if new_trips.select("NGOREVID").distinct().count() != sum(r.trips for r in found.values()):
        problems.append("the new days have repeated trip ids")
    for day in days:
        r = found.get(day)
        if r is None:
            problems.append(f"{day}: the file has no trips")
            continue
        if r.unique_trips != r.trips:
            problems.append(f"{day}: {r.trips - r.unique_trips} repeated trip ids")
        if r.incomplete:
            problems.append(f"{day}: {r.incomplete} trips without a required value")
        if r.wrong_day:
            problems.append(f"{day}: {r.wrong_day} trips of another day")
        if r.with_start < 0.5 * r.trips:
            problems.append(f"{day}: only {r.with_start} of {r.trips} trips have a start time")
        if day not in ACCEPT_SMALL_DAYS:
            if r.trips < 0.95 * before.get(day, 0):
                problems.append(f"{day}: {r.trips} trips, but the table already has {before[day]}")
            elif r.trips < 0.5 * typical:
                problems.append(f"{day}: only {r.trips} trips, a typical day has {typical:.0f}")
    if problems:
        raise ValueError("NOTHING WAS WRITTEN. " + "; ".join(problems))
    return {day: found[day].trips for day in days}

# COMMAND ----------

trips_per_day = {}
if days:
    new_trips = (
        spark.read
        .schema(TRIP_COLUMNS)
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .option("basePath", ARCHIVE)      # keeps service_date from the folder name
        .json([f"{ARCHIVE}/service_date={day}" for day in days])
        .withColumn("service_date", F.col("service_date").cast("date"))
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )
    trips_per_day = check_new_days(new_trips, days)
    start_load("bronze", days)

    writer = new_trips.write.mode("overwrite")
    if table_exists:
        day_list = ", ".join(f"DATE'{day}'" for day in days)
        writer = writer.option("replaceWhere", f"service_date IN ({day_list})")
    writer.saveAsTable(TRIPS)
    spark.sql(f"ALTER TABLE {TRIPS} CLUSTER BY (service_date)")

    # The new days were checked before they were written. Now count what is in the table.
    in_table = {
        str(r.service_date): r["count"]
        for r in spark.table(TRIPS).where(F.col("service_date").isin([date.fromisoformat(d) for d in days]))
        .groupBy("service_date").count().collect()
    }
    assert in_table == trips_per_day, f"written {in_table}, expected {trips_per_day}"

    version = datetime.now(timezone.utc).isoformat()
    write_log("bronze", {datetime.fromisoformat(d).date(): (n, version) for d, n in trips_per_day.items()})

missing = missing_days()
if missing:
    print("WARNING: days without data:", [str(day) for day in missing])
else:
    print("No missing day from the first loaded day until yesterday")

display(spark.table(LOAD_LOG).where("layer = 'bronze'").orderBy(F.col("service_date").desc()).limit(31))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Lines, stops and stop order

# COMMAND ----------

load_bronze(
    "line",
    "SHATKODU STRING, SHATADI STRING, TARIFE STRING, HAT_UZUNLUGU DOUBLE, SEFER_SURESI DOUBLE",
    "bronze_line",
)

load_bronze(
    "stop",
    """
    SDURAKKODU BIGINT, SDURAKADI STRING, KOORDINAT STRING, ILCEADI STRING, SYON STRING,
    AKILLI STRING, FIZIKI STRING, DURAK_TIPI STRING, ENGELLIKULLANIM STRING
    """,
    "bronze_stop",
)

load_bronze(
    "line_stop",
    """
    HATKODU STRING, YON STRING, SIRANO STRING, DURAKKODU STRING, DURAKADI STRING,
    XKOORDINATI STRING, YKOORDINATI STRING, DURAKTIPI STRING,
    ISLETMEBOLGE STRING, ISLETMEALTBOLGE STRING, ILCEADI STRING
    """,
    "bronze_line_stop",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Route patterns (GTFS)
# MAGIC
# MAGIC A line does not always take the same way. Line 97 runs nine patterns on a working day. The GTFS
# MAGIC files give the stops of every pattern.
# MAGIC
# MAGIC The source changes them rarely and `stop_times` has 6 million rows, so a version is loaded only once.

# COMMAND ----------

GTFS_FILES = {
    "bronze_gtfs_route": ("routes.csv", ";", """
        route_id STRING, agency_id STRING, route_short_name STRING, route_long_name STRING,
        route_type STRING, route_desc STRING, route_code STRING
    """),
    "bronze_gtfs_trip": ("trips.csv", ";", """
        trip_id BIGINT, route_id STRING, service_id STRING, trip_headsign STRING, direction_id STRING
    """),
    # Every line of stops.csv ends with one more separator, which makes an empty last column.
    "bronze_gtfs_stop": ("stops.csv", ";", """
        stop_id BIGINT, stop_code STRING, stop_name STRING, stop_desc STRING,
        stop_lat STRING, stop_lon STRING, location_type STRING, empty_column STRING
    """),
    "bronze_gtfs_stop_time": ("stop_times.csv.gz", ",", """
        trip_id BIGINT, stop_id BIGINT, stop_sequence INT,
        arrival_time STRING, departure_time STRING, timepoint INT
    """),
}


def load_gtfs(table, file_name, separator, columns, day):
    """Load one file of one GTFS version, if the table does not have that version yet."""
    target = f"{SCHEMA}.{table}"
    table_exists = spark.catalog.tableExists(target)
    if table_exists and spark.table(target).where(F.col("snapshot_date") == day).limit(1).count():
        print(table, day, "already loaded")
        return
    raw = (
        spark.read
        .schema(columns)
        .option("header", True)
        .option("sep", separator)
        .option("mode", "FAILFAST")
        .csv(f"{LANDING}/gtfs/date={day}/{file_name}")
        .withColumn("snapshot_date", F.to_date(F.lit(day)))
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
    )
    writer = raw.write.mode("overwrite")
    if table_exists:
        writer = writer.option("replaceWhere", f"snapshot_date = DATE'{day}'")
    writer.saveAsTable(target)
    print(table, day, spark.table(target).where(F.col("snapshot_date") == day).count(), "rows")


for folder in sorted(f.name.strip("/") for f in dbutils.fs.ls(f"{LANDING}/gtfs")):
    for table, (file_name, separator, columns) in GTFS_FILES.items():
        load_gtfs(table, file_name, separator, columns, folder.split("=")[1])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Checks
# MAGIC These numbers belong to the test week and to the lists of 27 December. They were counted in
# MAGIC the raw files before the upload and must never change.

# COMMAND ----------

expected = {
    "bronze_line": 781,
    "bronze_stop": 15146,
    "bronze_line_stop": 285,
}
for table, rows in expected.items():
    found = spark.table(f"{SCHEMA}.{table}").where("snapshot_date = '2026-12-27'").count()
    assert found == rows, f"{table}: expected {rows}, found {found}"

expected = {
    "bronze_gtfs_route": 9279,
    "bronze_gtfs_trip": 135625,
    "bronze_gtfs_stop": 15390,
    "bronze_gtfs_stop_time": 6155692,
}
for table, rows in expected.items():
    found = spark.table(f"{SCHEMA}.{table}").where("snapshot_date = '2026-03-17'").count()
    assert found == rows, f"{table}: expected {rows}, found {found}"

expected_trips = dict(zip(TEST_WEEK, [45160, 39212, 54869, 54821, 54507, 55001, 54961]))
in_log = read_log("bronze")
for day, rows in expected_trips.items():
    assert in_log[day][0] == rows, f"{day}: expected {rows}, found {in_log[day][0]}"
print("All checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. First look: bus C-386 on line 500T

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT SHATKODU, SGUZERGAHKODU, SKAPINUMARA, SGOREVDURUM,
# MAGIC        DTPLANLANANBASLANGICZAMANI, DTBASLAMAZAMANI, service_date
# MAGIC FROM workspace.istanbul_transit.bronze_trip_archive
# MAGIC WHERE SHATKODU = '500T' AND SKAPINUMARA = 'C-386' AND service_date = '2026-12-25'
# MAGIC ORDER BY DTPLANLANANBASLANGICZAMANI
