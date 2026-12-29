# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver
# MAGIC
# MAGIC Turns the Bronze tables into clean, typed tables with English names.
# MAGIC No trip is deleted: doubtful values are marked, not removed.
# MAGIC
# MAGIC | Table | One row is |
# MAGIC |---|---|
# MAGIC | `silver_trip` | one planned trip |
# MAGIC | `silver_route_snapshot` | one bus line in one downloaded list |
# MAGIC | `silver_route` | one bus line, as last seen |
# MAGIC | `silver_stop_snapshot` | one stop in one downloaded list |
# MAGIC | `silver_stop` | one stop, as last seen |
# MAGIC | `silver_route_stop` | one stop of a route and direction, in order (three sample lines) |
# MAGIC | `silver_pattern_stop` | one stop of a route pattern in one GTFS version, in order |

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

BRONZE = f"{SCHEMA}.bronze"
SILVER = f"{SCHEMA}.silver"

FULL_RELOAD = False     # True: build the trips again from all days, after a change in the code.
                        # Gold then builds all days again too.


def save(df, table):
    (
        df.withColumn("loaded_at", F.current_timestamp())
        .write.mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(f"{SILVER}_{table}")
    )
    print(table, spark.table(f"{SILVER}_{table}").count(), "rows")


def newest(df, *business_key):
    """Bronze keeps every downloaded file; use only the newest one for each key.

    The file path holds the date and time of the download, so it sorts by age.
    """
    order = Window.partitionBy(*business_key).orderBy(F.col("source_file").desc())
    return df.withColumn("age", F.rank().over(order)).where("age = 1").drop("age")


def last_seen(df, code):
    """The newest known row of each code, also if it left the list since then."""
    order = Window.partitionBy(code).orderBy(F.col("snapshot_date").desc())
    return df.withColumn("age", F.row_number().over(order)).where("age = 1").drop("age", "loaded_at")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Routes
# MAGIC
# MAGIC `silver_route_snapshot` keeps every list, because Gold needs them to build the history (SCD2).
# MAGIC If a list was downloaded twice on one day, the last file counts.

# COMMAND ----------

routes = newest(spark.table(f"{BRONZE}_line"), "snapshot_date").select(
    F.col("SHATKODU").alias("route_code"),
    F.col("SHATADI").alias("route_name"),
    F.col("TARIFE").alias("tariff"),
    F.col("HAT_UZUNLUGU").alias("length_km"),
    F.col("SEFER_SURESI").alias("planned_duration_minutes"),
    "snapshot_date",
)
save(routes, "route_snapshot")
save(last_seen(spark.table(f"{SILVER}_route_snapshot"), "route_code"), "route")

codes = spark.table(f"{SILVER}_route").select(F.translate("route_code", "Ş", "S").alias("code"))
assert codes.count() == codes.distinct().count(), "two lines have the same code after the Ş correction"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Trips
# MAGIC
# MAGIC Four things are fixed here:
# MAGIC
# MAGIC 1. `/Date(1798161900000)/` becomes a real date and time.
# MAGIC 2. `2001-01-01` means "no information", so it becomes NULL.
# MAGIC 3. The archive writes the letter Ş as S (`130S`). The real code (`130Ş`) comes from the route list.
# MAGIC 4. An empty vehicle number becomes NULL.
# MAGIC
# MAGIC Only new or reloaded days are read from Bronze. A day is always replaced as a whole.

# COMMAND ----------

def to_istanbul_time(column):
    """'/Date(milliseconds)/' -> Istanbul local time; placeholder dates -> NULL."""
    millis = F.regexp_extract(column, r"(-?\d+)", 1)
    instant = F.timestamp_millis(F.when(millis != "", millis.cast("bigint")))
    return F.when(instant >= "2010-01-01", instant).cast("timestamp_ntz")


def seconds_between(start, end):
    return F.timestamp_diff("SECOND", F.col(start), F.col(end))


# Archive spelling (S) -> real route code (Ş)
route_codes = spark.table(f"{SILVER}_route").select(
    F.translate("route_code", "Ş", "S").alias("archive_code"),
    F.col("route_code").alias("known_code"),
)

plan = plan_load("silver", f"{SILVER}_trip", FULL_RELOAD)
days = list(plan)

trips = (
    spark.table(f"{BRONZE}_trip_archive")
    .where(F.col("service_date").isin(days))
    .join(F.broadcast(route_codes), F.col("SHATKODU") == F.col("archive_code"), "left")
    .select(
        F.col("NGOREVID").alias("trip_id"),
        F.to_date(F.col("NKAYITGUNU").cast("string"), "yyyyMMdd").alias("service_date"),
        F.coalesce("known_code", "SHATKODU").alias("route_code"),
        F.col("known_code").isNotNull().alias("is_route_known"),
        F.col("SGUZERGAHKODU").alias("route_pattern_code"),
        F.nullif(F.regexp_extract("SGUZERGAHKODU", r"_([DG])_D", 1), F.lit("")).alias("direction"),
        F.col("SGUZERGAHKODU").rlike(r"_[DG]_D0$").alias("is_main_pattern"),
        F.nullif(F.trim("SKAPINUMARA"), F.lit("")).alias("door_no"),
        F.col("SGOREVDURUM").alias("status_code"),
        to_istanbul_time("DTPLANLANANBASLANGICZAMANI").alias("first_planned_start_at"),
        to_istanbul_time("DTDUZENLENENBASLANGICZAMANI").alias("rescheduled_start_at"),
        to_istanbul_time("DTBASLAMAZAMANI").alias("actual_start_at"),
        to_istanbul_time("DTBITISZAMANI").alias("actual_end_at"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Now the measures. Delay is reported against the **first** plan; the delay against the
# MAGIC rescheduled time is kept next to it.
# MAGIC
# MAGIC Two separate marks, so that a bad end time does not spoil a good departure:
# MAGIC
# MAGIC - `has_doubtful_start`: started more than 30 minutes early or 2 hours late.
# MAGIC - `has_doubtful_duration`: lasted zero, negative or more than 5 hours.
# MAGIC
# MAGIC These limits are our own assumption.

# COMMAND ----------

trips = (
    trips
    .withColumn("start_delay_seconds", seconds_between("first_planned_start_at", "actual_start_at"))
    .withColumn("delay_vs_rescheduled_seconds", seconds_between("rescheduled_start_at", "actual_start_at"))
    .withColumn("duration_seconds", seconds_between("actual_start_at", "actual_end_at"))
    .withColumn(
        "has_doubtful_start",
        F.coalesce(~F.col("start_delay_seconds").between(-1800, 7200), F.lit(False)),
    )
    .withColumn(
        "has_doubtful_duration",
        F.coalesce(~F.col("duration_seconds").between(1, 18000), F.lit(False)),
    )
    .withColumn("loaded_at", F.current_timestamp())
)
check_before_write(trips, plan)
start_load("silver", days)
replace_days(trips, f"{SILVER}_trip", "service_date", days, FULL_RELOAD)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Stops and stop order

# COMMAND ----------

def coordinate(position):
    """Read one number from 'POINT (longitude latitude)'."""
    return F.regexp_extract("KOORDINAT", r"POINT \(([\d.]+) ([\d.]+)\)", position).cast("double")


stops = newest(spark.table(f"{BRONZE}_stop"), "snapshot_date").select(
    F.col("SDURAKKODU").alias("stop_code"),
    F.trim("SDURAKADI").alias("stop_name"),
    F.col("ILCEADI").alias("district"),
    F.col("SYON").alias("heading_to"),
    F.col("DURAK_TIPI").alias("stop_type"),
    coordinate(1).alias("longitude"),
    coordinate(2).alias("latitude"),
    "snapshot_date",
)
save(stops, "stop_snapshot")
save(last_seen(spark.table(f"{SILVER}_stop_snapshot"), "stop_code"), "stop")

route_stops = newest(spark.table(f"{BRONZE}_line_stop"), "HATKODU").select(
    F.col("HATKODU").alias("route_code"),
    F.col("YON").alias("direction"),
    F.col("SIRANO").cast("int").alias("stop_sequence"),
    F.col("DURAKKODU").cast("bigint").alias("stop_code"),
    "snapshot_date",
)
save(route_stops, "route_stop")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Stops of each route pattern
# MAGIC
# MAGIC GTFS repeats the stops for every trip. All trips of a pattern have the same stops, so one copy
# MAGIC is enough: 6.2 million rows become 129,072. If a new version breaks this rule, it is not written.
# MAGIC
# MAGIC Every GTFS version stays in the table, each with its `snapshot_date`. Gold uses the newest version
# MAGIC that has the pattern, so a pattern that is gone from the newest files does not lose its stops.
# MAGIC
# MAGIC Three things are fixed here:
# MAGIC
# MAGIC 1. Turkish letters in the route codes are broken in the source (`Ãœ` instead of `Ü`).
# MAGIC 2. GTFS has its own stop numbers. They are replaced by the public stop code.
# MAGIC 3. In 9 patterns the order has a gap or the same number twice. The stops are numbered again from 1.
# MAGIC
# MAGIC The code is written as in the trip archive, with S for Ş, so it fits `silver_trip`. The
# MAGIC coordinates in the GTFS file are damaged; the ones from the stop list are used instead.

# COMMAND ----------

BROKEN_LETTERS = {
    "Ã‡": "Ç", "Ãœ": "Ü", "Ã–": "Ö", "Ä°": "İ", "Ã‚": "Â", "Å\x9e": "Ş", "Ä\x9e": "Ğ",
}


def repair_letters(column):
    result = F.col(column)
    for broken, letter in BROKEN_LETTERS.items():
        result = F.replace(result, F.lit(broken), F.lit(letter))
    return result


def gtfs(name, day):
    return spark.table(f"{BRONZE}_gtfs_{name}").where(F.col("snapshot_date") == day)


PATTERN_STOPS = f"{SILVER}_pattern_stop"


def versions_in(table):
    return {r.snapshot_date for r in spark.table(table).select("snapshot_date").distinct().collect()}


def load_pattern_stops(gtfs_day):
    """Add one GTFS version; the versions that are already in the table are not touched."""
    pattern_of_trip = (
        gtfs("trip", gtfs_day)
        .join(gtfs("route", gtfs_day).where("route_id IS NOT NULL AND route_code IS NOT NULL"), "route_id")
        .select("trip_id", F.translate(repair_letters("route_code"), "Ş", "S").alias("route_pattern_code"))
    )
    code_of_stop = gtfs("stop", gtfs_day).select("stop_id", F.col("stop_code").cast("bigint").alias("stop_code"))
    trips_of_pattern = pattern_of_trip.groupBy("route_pattern_code").agg(F.count("*").alias("trips"))
    in_order = Window.partitionBy("route_pattern_code").orderBy("source_sequence", "stop_id")
    pattern_stops = (
        gtfs("stop_time", gtfs_day)
        .withColumnRenamed("stop_sequence", "source_sequence")
        .join(F.broadcast(pattern_of_trip), "trip_id")
        .groupBy("route_pattern_code", "source_sequence", "stop_id")
        .agg(F.count("*").alias("trips_with_stop"))
        .join(F.broadcast(trips_of_pattern), "route_pattern_code")
        .join(F.broadcast(code_of_stop), "stop_id", "left")
        .withColumn("stop_sequence", F.row_number().over(in_order))
        .withColumn("snapshot_date", F.lit(gtfs_day))
    )
    wrong = pattern_stops.where("trips_with_stop <> trips OR stop_code IS NULL").count()
    if wrong:
        raise ValueError(f"{gtfs_day} WAS NOT WRITTEN. {wrong} pattern stops are not the same in all trips or have no code")
    writer = (
        pattern_stops.select("route_pattern_code", "stop_sequence", "stop_code", "snapshot_date")
        .withColumn("loaded_at", F.current_timestamp())
        .write.mode("overwrite")
    )
    if spark.catalog.tableExists(PATTERN_STOPS):
        writer = writer.option("replaceWhere", f"snapshot_date = DATE'{gtfs_day}'")
    writer.saveAsTable(PATTERN_STOPS)
    print("pattern_stop", gtfs_day, "written")


gtfs_days = versions_in(f"{BRONZE}_gtfs_stop_time")
have = versions_in(PATTERN_STOPS) if spark.catalog.tableExists(PATTERN_STOPS) and not FULL_RELOAD else set()
for gtfs_day in sorted(gtfs_days - have):
    load_pattern_stops(gtfs_day)
print("pattern_stop:", len(gtfs_days - have), "new GTFS versions,", len(gtfs_days), "in total")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Checks
# MAGIC The expected numbers of the test week (19-25 December 2026) were calculated from the raw
# MAGIC files, outside Databricks.

# COMMAND ----------

if is_test_week_loaded(plan):
    result = spark.sql(f"""
        SELECT count(*)                                    AS trips,
               count(DISTINCT trip_id)                     AS unique_trips,
               count_if(NOT is_route_known)                AS unknown_routes,
               count_if(route_code LIKE '%Ş%')             AS corrected_routes,
               count_if(direction IS NULL)                 AS no_direction,
               count_if(is_main_pattern)                   AS main_pattern,
               count_if(door_no IS NULL)                   AS no_vehicle,
               count(start_delay_seconds)                  AS measurable_delay,
               count_if(start_delay_seconds > 300)         AS late_over_5_min,
               count(duration_seconds)                     AS measurable_duration,
               count_if(has_doubtful_start)                AS doubtful_start,
               count_if(has_doubtful_duration)             AS doubtful_duration
        FROM {SILVER}_trip
        WHERE service_date BETWEEN '2026-12-19' AND '2026-12-25'
    """).first().asDict()

    expected = {
        "trips": 358531, "unique_trips": 358531, "unknown_routes": 33, "corrected_routes": 5864,
        "no_direction": 33, "main_pattern": 252793, "no_vehicle": 3780,
        "measurable_delay": 330406, "late_over_5_min": 34526, "measurable_duration": 314768,
        "doubtful_start": 587, "doubtful_duration": 98,
    }
    for name, value in expected.items():
        print(f"{name:20} {result[name]:>7}")
        assert result[name] == value, f"{name}: expected {value}, found {result[name]}"

unmatched = (
    spark.table(f"{SILVER}_route_stop")
    .join(spark.table(f"{SILVER}_stop"), "stop_code", "left_anti")
    .count()
)
assert unmatched == 0, f"{unmatched} route stops have no stop record"

# Two sources, one answer? The live service gives the stops of the main pattern (D0) of the sample lines.
columns = ["route_pattern_code", "stop_sequence", "stop_code"]
main_pattern = F.concat_ws("_", F.translate("route_code", "Ş", "S"), "direction", F.lit("D0"))
from_service = spark.table(f"{SILVER}_route_stop").withColumn("route_pattern_code", main_pattern).select(columns)
different = from_service.join(newest_pattern_stops(), columns, "left_anti").count()
print("Stops of the sample lines that are different in GTFS:", different)

first_version = date(2026, 3, 17)       # counted in the raw files, outside Databricks
if first_version in gtfs_days:
    table = spark.table(PATTERN_STOPS).where(F.col("snapshot_date") == first_version)
    found = (table.select("route_pattern_code").distinct().count(), table.count())
    assert found == (2876, 129072), f"pattern stops: found {found}"

write_log("silver", plan)     # only now the days count as finished
print("All checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Bus C-386 again, now readable

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT route_code, direction, first_planned_start_at, rescheduled_start_at, actual_start_at, actual_end_at,
# MAGIC        round(start_delay_seconds / 60, 1) AS delay_minutes,
# MAGIC        round(duration_seconds / 60)       AS duration_minutes
# MAGIC FROM workspace.istanbul_transit.silver_trip
# MAGIC WHERE route_code = '500T' AND door_no = 'C-386' AND service_date = '2026-12-25'
# MAGIC ORDER BY first_planned_start_at
