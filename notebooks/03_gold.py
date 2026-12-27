# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold
# MAGIC
# MAGIC Builds the star schema from Silver.
# MAGIC
# MAGIC | Table | One row is |
# MAGIC |---|---|
# MAGIC | `fact_trip` | one planned trip |
# MAGIC | `dim_route_history` | one version of one bus line (SCD2) |
# MAGIC | `dim_route` (view) | one bus line as it is now |
# MAGIC | `dim_vehicle` | one bus |
# MAGIC | `dim_date` | one calendar day |
# MAGIC | `dim_trip_status` | one status code |
# MAGIC | `dim_stop_history` | one version of one stop (SCD2) |
# MAGIC | `dim_stop` (view) | one stop as it is now |
# MAGIC | `bridge_route_stop` | one stop of a route and direction, in order |
# MAGIC | `report_route_daily` (view) | one route and direction on one day |
# MAGIC | `report_route_hourly` (view) | one route and direction in one planned hour |
# MAGIC | `report_load_status` (view) | one calendar day: is it loaded in every layer? |
# MAGIC
# MAGIC Every dimension has a row with key `-1` for "unknown", so no trip is lost in a join.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

SILVER = f"{SCHEMA}.silver"
GOLD = SCHEMA

FULL_RELOAD = False     # True: build the fact table again from all days, after a change in the code


def key_of(column):
    """Same business key -> same number on every run. A missing value -> -1."""
    return F.when(F.col(column).isNull(), F.lit(-1)).otherwise(F.xxhash64(column))


def save(df, table):
    (
        df.withColumn("loaded_at", F.current_timestamp())
        .write.mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(f"{GOLD}.{table}")
    )
    print(table, spark.table(f"{GOLD}.{table}").count(), "rows")


def with_unknown(df, key, **values):
    """Add the -1 row; columns that are not given stay NULL."""
    unknown = spark.range(1).select(
        *[
            F.lit(-1 if c.name == key else values.get(c.name)).cast(c.dataType).alias(c.name)
            for c in df.schema
        ]
    )
    return df.unionByName(unknown)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dimensions
# MAGIC
# MAGIC ### Lines and stops: SCD2
# MAGIC
# MAGIC The source gives only today's list, so we build the history ourselves by comparing the lists.
# MAGIC Every list that is not older than the last known change is compared, oldest first. A list
# MAGIC that was already used changes nothing, so running again is safe.
# MAGIC
# MAGIC | In the new list | What happens |
# MAGIC |---|---|
# MAGIC | same as before | nothing |
# MAGIC | something changed | the old version is closed, a new one is opened |
# MAGIC | new code | first version is opened |
# MAGIC | code is missing | the version is closed and marked `is_deleted`; no row is ever removed |
# MAGIC | code came back | a new version is opened |
# MAGIC
# MAGIC `valid_to` is exclusive and empty for an open version. Our first list is from 27 December 2026.
# MAGIC Its versions start on 1900-01-01, so for older trips the name and length are an assumption.

# COMMAND ----------

FIRST_DAY = "1900-01-01"


def update_history(table, key, code, attributes, snapshots, unknown):
    """Bring an SCD2 table up to date with all lists in `snapshots`."""
    target = f"{GOLD}.{table}"
    columns = ", ".join([code, *attributes])
    lists = {r.snapshot_date: r for r in snapshots.groupBy("snapshot_date").agg(
        F.count("*").alias("rows"), F.countDistinct(code).alias("codes")).collect()}
    for day, r in lists.items():
        if r.rows != r.codes:
            raise ValueError(f"{table}: list of {day} has a repeated or empty {code}")
    snapshots.createOrReplaceTempView("snapshots")

    if not spark.catalog.tableExists(target):
        first = snapshots.where(F.col("snapshot_date") == min(lists)).select(
            F.xxhash64(code, F.to_date(F.lit(FIRST_DAY))).alias(key),
            code, *attributes,
            F.to_date(F.lit(FIRST_DAY)).alias("valid_from"),
            F.lit(None).cast("date").alias("valid_to"),
            F.lit(True).alias("is_current"),
            F.lit(False).alias("is_deleted"),
        )
        save(with_unknown(first, key, valid_from=FIRST_DAY, is_current=True, is_deleted=False, **unknown), table)

    last_change = spark.sql(f"SELECT max(greatest(valid_from, valid_to)) FROM {target}").first()[0]
    is_changed = "NOT (" + " AND ".join(f"t.{c} <=> s.{c}" for c in attributes) + ")"
    for day in sorted(d for d in lists if d >= last_change):
        open_versions = spark.table(target).where(f"is_current AND {key} <> -1").count()
        if lists[day].rows < 0.9 * open_versions:
            raise ValueError(f"{table}: list of {day} has {lists[day].rows} rows, expected about {open_versions}")
        # A changed code needs two actions: close the old version and insert the new one. So it is
        # in the source twice; the second copy has no match_code and always goes to INSERT.
        spark.sql(f"""
            MERGE INTO {target} AS t
            USING (
                SELECT {code} AS match_code, {columns}
                FROM snapshots WHERE snapshot_date = DATE'{day}'
                UNION ALL
                SELECT NULL AS match_code, {", ".join(f"s.{c}" for c in [code, *attributes])}
                FROM snapshots s
                JOIN {target} t ON t.{code} = s.{code} AND t.is_current
                WHERE s.snapshot_date = DATE'{day}' AND {is_changed}
            ) AS s
            ON t.{code} = s.match_code AND t.is_current
            WHEN MATCHED AND {is_changed} THEN
                UPDATE SET valid_to = DATE'{day}', is_current = false, loaded_at = current_timestamp()
            WHEN NOT MATCHED THEN
                INSERT ({key}, {columns}, valid_from, valid_to, is_current, is_deleted, loaded_at)
                VALUES (xxhash64(s.{code}, DATE'{day}'), {", ".join(f"s.{c}" for c in [code, *attributes])},
                        DATE'{day}', NULL, true, false, current_timestamp())
            WHEN NOT MATCHED BY SOURCE AND t.is_current AND t.{key} <> -1 THEN
                UPDATE SET valid_to = DATE'{day}', is_current = false, is_deleted = true,
                           loaded_at = current_timestamp()
        """)
        r = spark.sql(f"""
            SELECT count_if(valid_from = DATE'{day}')                  AS opened,
                   count_if(valid_to = DATE'{day}')                    AS closed,
                   count_if(valid_to = DATE'{day}' AND is_deleted)     AS left_the_list
            FROM {target}
        """).first()
        print(f"{table}, list of {day}: {r.opened} versions opened, {r.closed} closed, "
              f"{r.left_the_list} of them left the list")


update_history(
    "dim_route_history", "route_key", "route_code",
    ["route_name", "tariff", "length_km", "planned_duration_minutes"],
    spark.table(f"{SILVER}_route_snapshot"),
    unknown={"route_code": "?", "route_name": "Unknown"},
)
update_history(
    "dim_stop_history", "stop_key", "stop_code",
    ["stop_name", "district", "stop_type", "longitude", "latitude"],
    spark.table(f"{SILVER}_stop_snapshot"),
    unknown={"stop_name": "Unknown"},
)
for name in ["dim_route", "dim_stop"]:
    spark.sql(f"""
        CREATE OR REPLACE VIEW {GOLD}.{name} AS
        SELECT * EXCEPT (is_current, is_deleted) FROM {GOLD}.{name}_history WHERE is_current
    """)

# COMMAND ----------

dim_date = (
    spark.sql("SELECT explode(sequence(DATE'2022-01-01', DATE'2027-12-31')) AS full_date")
    .select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        (F.weekday("full_date") + 1).alias("day_of_week"),      # 1 = Monday
        F.date_format("full_date", "EEEE").alias("day_name"),
        (F.weekday("full_date") >= 5).alias("is_weekend"),
    )
)
save(dim_date, "dim_date")

# The meanings below are our reading of the data, not taken from an official document.
dim_trip_status = spark.createDataFrame(
    [
        (1, "T", "Completed"),
        (2, "I", "Cancelled"),
        (3, "YK", "Left unfinished"),
        (4, "B", "No vehicle assigned"),
        (5, "A", "Not known"),              # first seen on 2026-12-20, one trip
        (-1, "?", "Unknown"),
    ],
    "status_key INT, status_code STRING, assumed_meaning STRING",
)
save(dim_trip_status, "dim_trip_status")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Stops of each route

# COMMAND ----------

def last_version(table, key, code):
    """The newest version of each code, also if it left the list."""
    order = Window.partitionBy(code).orderBy(F.col("valid_from").desc())
    return (
        spark.table(f"{GOLD}.{table}")
        .withColumn("age", F.row_number().over(order)).where("age = 1")
        .select(code, key)
    )


bridge_route_stop = (
    spark.table(f"{SILVER}_route_stop")
    .join(last_version("dim_route_history", "route_key", "route_code"), "route_code", "left")
    .join(last_version("dim_stop_history", "stop_key", "stop_code"), "stop_code", "left")
    .select(
        F.coalesce("route_key", F.lit(-1)).alias("route_key"),
        F.coalesce("stop_key", F.lit(-1)).alias("stop_key"),
        "direction", "stop_sequence",
    )
)
save(bridge_route_stop, "bridge_route_stop")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fact table
# MAGIC
# MAGIC Dimensions are small, so they are built again every time. The fact table grows every day, so
# MAGIC only new or reloaded days are written. `dim_vehicle` grows with it: new buses are added.
# MAGIC
# MAGIC `route_key` points to the version of the line that was valid on the day of the trip. If no
# MAGIC version was valid (a trip after the line left the list), the version before it is used, or
# MAGIC else the first one. A day is also written again when a newer list changes its versions.
# MAGIC
# MAGIC `route_code` stays in the fact table, so a line that is in no list keeps its own code.

# COMMAND ----------

def with_route_version(df):
    """Add route_key and is_exact_version to rows with route_code and service_date."""
    versions = spark.table(f"{GOLD}.dim_route_history").where("route_key <> -1").select(
        "route_code", F.col("route_key").alias("version_key"), "valid_from", "valid_to"
    )
    best_first = Window.partitionBy("route_code", "service_date").orderBy(
        F.expr("valid_from <= service_date").desc(),
        F.expr("abs(datediff(service_date, valid_from))"),
    )
    chosen = (
        df.select("route_code", "service_date").distinct()
        .join(F.broadcast(versions), "route_code")
        .withColumn("choice", F.row_number().over(best_first)).where("choice = 1")
        .select(
            "route_code", "service_date", "version_key",
            F.expr("service_date >= valid_from AND (valid_to IS NULL OR service_date < valid_to)")
            .alias("is_exact_version"),
        )
    )
    return (
        df.join(F.broadcast(chosen), ["route_code", "service_date"], "left")
        .withColumn("version_key", F.coalesce("version_key", F.lit(-1)))
    )


def history_state():
    """Time of the last change in the history of the lines."""
    return str(spark.table(f"{GOLD}.dim_route_history").agg(F.max("loaded_at")).first()[0])


def read_fact_state():
    """The history state that fact_trip was built with; it is saved as a table property."""
    properties = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {GOLD}.fact_trip").collect()}
    return properties.get("transit.route_history_state")


def days_with_old_versions():
    """Loaded days whose trips point to another version than the history gives now.

    This reads all days, so it runs only if the history changed since the last finished load.
    """
    if history_state() == read_fact_state():
        return []
    loaded = spark.table(f"{GOLD}.fact_trip").select(
        F.to_date(F.col("service_date_key").cast("string"), "yyyyMMdd").alias("service_date"),
        "route_code", "route_key",
    ).distinct()
    changed = with_route_version(loaded).where("route_key <> version_key")
    return sorted(r.service_date for r in changed.select("service_date").distinct().collect())

# COMMAND ----------

status = spark.table(f"{GOLD}.dim_trip_status").select("status_key", "status_code")

silver_trip = spark.table(f"{SILVER}_trip").withColumn(
    "service_date_key", F.date_format("service_date", "yyyyMMdd").cast("int")
)
plan = plan_load("gold", f"{GOLD}.fact_trip", FULL_RELOAD)
if not FULL_RELOAD and spark.catalog.tableExists(f"{GOLD}.fact_trip"):
    in_bronze = read_log("bronze")
    old_versions = [day for day in days_with_old_versions() if day not in plan]
    plan.update({day: in_bronze[day] for day in old_versions})
    print("Days to load again for a new line version:", [str(day) for day in old_versions] or "nothing")
days = [int(day.strftime("%Y%m%d")) for day in plan]

fact_trip = (
    with_route_version(silver_trip.where(F.col("service_date").isin(list(plan))))
    .join(F.broadcast(status), "status_code", "left")
    .select(
        "trip_id",
        "service_date_key",
        F.col("version_key").alias("route_key"),
        "route_code",
        key_of("door_no").alias("vehicle_key"),
        F.coalesce("status_key", F.lit(-1)).alias("status_key"),
        "route_pattern_code", "direction", "is_main_pattern",
        F.hour("first_planned_start_at").alias("planned_hour"),
        "first_planned_start_at", "rescheduled_start_at", "actual_start_at", "actual_end_at",
        "start_delay_seconds", "delay_vs_rescheduled_seconds", "duration_seconds",
        (F.col("first_planned_start_at") != F.col("rescheduled_start_at")).alias("is_rescheduled"),
        "has_doubtful_start", "has_doubtful_duration",
        F.current_timestamp().alias("loaded_at"),
    )
)

vehicles = f"{GOLD}.dim_vehicle"
if not spark.catalog.tableExists(vehicles):
    unknown = spark.createDataFrame([(-1, "?")], "vehicle_key BIGINT, door_no STRING")
    save(unknown, "dim_vehicle")
if plan:
    (
        silver_trip.where(F.col("service_date").isin(list(plan)) & F.col("door_no").isNotNull())
        .select(key_of("door_no").alias("vehicle_key"), "door_no").distinct()
        .createOrReplaceTempView("vehicles_of_new_days")
    )
    spark.sql(f"""
        MERGE INTO {vehicles} AS t
        USING vehicles_of_new_days AS s ON t.vehicle_key = s.vehicle_key
        WHEN NOT MATCHED THEN INSERT (vehicle_key, door_no, loaded_at)
                              VALUES (s.vehicle_key, s.door_no, current_timestamp())
    """)

check_before_write(fact_trip, {int(day.strftime("%Y%m%d")): value for day, value in plan.items()}, "service_date_key")
replace_days(fact_trip, f"{GOLD}.fact_trip", "service_date_key", days, FULL_RELOAD)
if read_fact_state() != history_state():
    spark.sql(f"ALTER TABLE {GOLD}.fact_trip SET TBLPROPERTIES ('transit.route_history_state' = '{history_state()}')")
write_log("gold", plan)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Report views
# MAGIC
# MAGIC Both views have the same measures. Only the size of the group is different: a whole day or
# MAGIC one planned hour. New measures are added once, here; the fact table does not have to change.
# MAGIC
# MAGIC | Indicator | Rule |
# MAGIC |---|---|
# MAGIC | Late | left more than 5 minutes after the first plan |
# MAGIC | Early | left more than 1 minute before the first plan |
# MAGIC | Rescheduled | the first plan and the rescheduled time are different; share of all planned trips |
# MAGIC | Coverage | share of planned trips with a usable departure time |
# MAGIC
# MAGIC Late and early percentages are `NULL` ("no information") when coverage is below 80%. A route
# MAGIC without records must never look punctual. The counts are always shown.
# MAGIC The 1 minute and 80% limits are our own assumption.

# COMMAND ----------

def percent(condition, total):
    return f"round(100 * try_divide(count_if({condition}), {total}), 1)"


def percent_if_covered(condition):
    return f"CASE WHEN {COVERED} THEN {percent(condition, 'count_if(is_measured)')} END"


COVERED = "count_if(is_measured) >= 0.8 * count(*)"
LATE = "is_measured AND start_delay_seconds > 300"
EARLY = "is_measured AND start_delay_seconds < -60"

MEASURES = f"""
       count(*)                                          AS planned_trips,
       count_if(is_measured)                             AS measured_trips,
       {percent("is_measured", "count(*)")}              AS coverage_percent,
       {COVERED}                                         AS has_enough_data,

       count_if({LATE})                                  AS late_trips,
       {percent_if_covered(LATE)}                        AS late_percent,
       {percent_if_covered("is_measured AND delay_vs_rescheduled_seconds > 300")}
                                                         AS late_percent_vs_rescheduled,
       count_if({EARLY})                                 AS early_trips,
       {percent_if_covered(EARLY)}                       AS early_percent,
       count_if(is_rescheduled)                          AS rescheduled_trips,
       {percent("is_rescheduled", "count(*)")}           AS rescheduled_percent,

       round(min(start_delay_seconds)    FILTER (WHERE is_measured) / 60, 1) AS min_delay_minutes,
       round(median(start_delay_seconds) FILTER (WHERE is_measured) / 60, 1) AS median_delay_minutes,
       round(avg(start_delay_seconds)    FILTER (WHERE is_measured) / 60, 1) AS avg_delay_minutes,
       round(max(start_delay_seconds)    FILTER (WHERE is_measured) / 60, 1) AS max_delay_minutes,
       round(avg(duration_seconds) FILTER (WHERE NOT has_doubtful_duration) / 60, 1)
                                                         AS avg_duration_minutes
"""


def create_report(name, group_columns):
    spark.sql(f"""
    CREATE OR REPLACE VIEW {GOLD}.{name} AS
    WITH trip AS (
        SELECT d.full_date AS service_date, r.route_name,          -- the name on that day
               to_date(f.first_planned_start_at) AS planned_date,   -- after midnight: the next day
               f.*,
               f.start_delay_seconds IS NOT NULL AND NOT f.has_doubtful_start AS is_measured
        FROM {GOLD}.fact_trip f
        JOIN {GOLD}.dim_date  d ON d.date_key  = f.service_date_key
        JOIN {GOLD}.dim_route_history r ON r.route_key = f.route_key
    )
    SELECT {group_columns}, {MEASURES}
    FROM trip
    GROUP BY {group_columns}
    """)


create_report("report_route_daily", "service_date, route_code, route_name, direction")
create_report(
    "report_route_hourly",
    "service_date, route_code, route_name, direction, planned_date, planned_hour",
)

# COMMAND ----------

# MAGIC %md
# MAGIC A day without data must be visible too, not just absent.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.report_load_status AS
WITH calendar AS (
    SELECT explode(sequence(min(service_date), max(service_date))) AS service_date FROM {LOAD_LOG}
),
layers AS (
    SELECT service_date,
           max(trips)   FILTER (WHERE layer = 'bronze') AS bronze_trips,
           max(trips)   FILTER (WHERE layer = 'silver') AS silver_trips,
           max(trips)   FILTER (WHERE layer = 'gold')   AS gold_trips,
           max(version) FILTER (WHERE layer = 'bronze') AS bronze_version,
           max(version) FILTER (WHERE layer = 'silver') AS silver_version,
           max(version) FILTER (WHERE layer = 'gold')   AS gold_version
    FROM {LOAD_LOG}
    GROUP BY service_date
)
SELECT c.service_date, bronze_trips, silver_trips, gold_trips,
       CASE WHEN bronze_version IS NULL THEN 'No data'
            WHEN bronze_version = silver_version AND bronze_version = gold_version THEN 'Loaded'
            ELSE 'Not finished' END AS status
FROM calendar c
LEFT JOIN layers l ON l.service_date = c.service_date
""")
display(spark.table(f"{GOLD}.report_load_status").orderBy("service_date"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Checks

# COMMAND ----------

fact = spark.table(f"{GOLD}.fact_trip")
assert fact.count() == spark.table(f"{SILVER}_trip").count(), "trips were lost or duplicated"

new_trips = fact.where(F.col("service_date_key").isin(days))     # only the days of this run
new_codes = new_trips.where("status_key = -1").count() if days else 0
if new_codes:
    print(f"WARNING: {new_codes} trips have a status code that is not in dim_trip_status")

# Every key is unique in its dimension, and every fact key exists there.
for table, key, fact_key in [
    ("dim_route_history", "route_key", "route_key"),
    ("dim_vehicle", "vehicle_key", "vehicle_key"),
    ("dim_date", "date_key", "service_date_key"),
    ("dim_trip_status", "status_key", "status_key"),
]:
    dim = spark.table(f"{GOLD}.{table}")
    assert dim.count() == dim.select(key).distinct().count(), f"{table}: repeated key"
    if days:
        orphans = new_trips.join(dim, new_trips[fact_key] == dim[key], "left_anti").count()
        assert orphans == 0, f"{table}: {orphans} trips have no match"

# History: versions of one code never overlap, and only the last one can be open.
for table, key, code in [
    ("dim_route_history", "route_key", "route_code"), ("dim_stop_history", "stop_key", "stop_code"),
]:
    in_time = Window.partitionBy(code).orderBy("valid_from")
    history = spark.table(f"{GOLD}.{table}")
    assert history.count() == history.select(key).distinct().count(), f"{table}: repeated key"
    wrong = history.withColumn("next_from", F.lead("valid_from").over(in_time)).where("""
        valid_to <= valid_from OR is_current <> (valid_to IS NULL) OR (is_current AND is_deleted)
        OR (next_from IS NOT NULL AND (valid_to IS NULL OR valid_to > next_from))
    """).count()
    assert wrong == 0, f"{table}: {wrong} versions with wrong dates"

if days:
    not_exact = with_route_version(
        new_trips.select(
            F.to_date(F.col("service_date_key").cast("string"), "yyyyMMdd").alias("service_date"), "route_code"
        )
    ).where("NOT is_exact_version").count()
    if not_exact:
        print(f"WARNING: {not_exact} trips ran on a day when their line was not in the list")

bridge = spark.table(f"{GOLD}.bridge_route_stop")
assert bridge.where("route_key = -1 OR stop_key = -1").count() == 0, "a route stop has no line or stop"

if is_test_week_loaded(plan):
    week = fact.where("service_date_key BETWEEN 20261219 AND 20261225")
    assert week.count() == 358531, "test week: unexpected number of trips"
    assert week.where("route_key = -1").count() == 33, "unexpected number of unknown routes"
    assert week.where("vehicle_key = -1").count() == 3780, "unexpected number of missing vehicles"

    # Both reports must give the test week totals calculated from the raw files, outside Databricks.
    expected = {
        "planned_trips": 358531, "measured_trips": 329819, "late_trips": 34297,
        "early_trips": 13098, "rescheduled_trips": 43005,
    }
    for view in ["report_route_daily", "report_route_hourly"]:
        report = spark.table(f"{GOLD}.{view}").where("service_date BETWEEN '2026-12-19' AND '2026-12-25'")
        totals = report.agg(*[F.sum(c).alias(c) for c in expected]).first().asDict()
        assert totals == expected, f"{view}: {totals}"
        assert report.where("NOT has_enough_data AND late_percent IS NOT NULL").count() == 0
        print(view, totals)

    row = (
        spark.table(f"{GOLD}.report_route_daily")
        .where("service_date = '2026-12-25' AND route_code = '146T' AND direction = 'D'")
        .first()
    )
    assert (row["planned_trips"], row["measured_trips"], row["late_trips"]) == (71, 69, 34)
print("All checks passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The week at a glance

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT r.service_date, d.day_name,
# MAGIC        sum(planned_trips)                                            AS planned_trips,
# MAGIC        round(100 * sum(measured_trips) / sum(planned_trips), 1)      AS coverage_percent,
# MAGIC        round(100 * sum(late_trips) / sum(measured_trips), 1)         AS late_percent,
# MAGIC        round(100 * sum(early_trips) / sum(measured_trips), 1)        AS early_percent,
# MAGIC        round(100 * sum(rescheduled_trips) / sum(planned_trips), 1)   AS rescheduled_percent
# MAGIC FROM workspace.istanbul_transit.report_route_daily r
# MAGIC JOIN workspace.istanbul_transit.dim_date d ON d.full_date = r.service_date
# MAGIC GROUP BY r.service_date, d.day_name
# MAGIC ORDER BY r.service_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. One passenger question
# MAGIC
# MAGIC "I take the 500T in the evening. Is it always late, or was it only that Friday?"

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT service_date, direction,
# MAGIC        sum(planned_trips) AS planned_trips, sum(measured_trips) AS measured_trips,
# MAGIC        sum(late_trips) AS late_trips, sum(early_trips) AS early_trips,
# MAGIC        sum(rescheduled_trips) AS rescheduled_trips
# MAGIC FROM workspace.istanbul_transit.report_route_hourly
# MAGIC WHERE route_code = '500T' AND planned_hour IN (18, 19)
# MAGIC GROUP BY service_date, direction
# MAGIC ORDER BY direction, service_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Where we must say "no information"

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT route_code, route_name, direction, count(*) AS days_without_information,
# MAGIC        sum(planned_trips) AS planned_trips, sum(measured_trips) AS measured_trips
# MAGIC FROM workspace.istanbul_transit.report_route_daily
# MAGIC WHERE NOT has_enough_data
# MAGIC GROUP BY route_code, route_name, direction
# MAGIC ORDER BY planned_trips DESC
# MAGIC LIMIT 20
