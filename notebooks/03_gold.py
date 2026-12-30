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
# MAGIC | `dim_route_change` | one line that ended before our first list, and what came after it |
# MAGIC | `dim_vehicle` | one bus |
# MAGIC | `dim_date` | one calendar day |
# MAGIC | `dim_trip_status` | one status code |
# MAGIC | `dim_stop_history` | one version of one stop (SCD2) |
# MAGIC | `dim_stop` (view) | one stop as it is now |
# MAGIC | `dim_route_pattern` | one route pattern: a line, a direction and a variant |
# MAGIC | `bridge_pattern_stop` | one stop of a route pattern, in order |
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
# MAGIC `load_log` remembers the content of every list that was used. Only new lists are compared.
# MAGIC
# MAGIC If a list arrives late, or a day gets a second, corrected list, the history first goes **back
# MAGIC to the day before that list**. Then all lists from that day on are compared again, oldest first.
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


def go_back_to(target, key, day):
    """Undo every change that was made on this day or later."""
    spark.sql(f"DELETE FROM {target} WHERE valid_from >= DATE'{day}' AND {key} <> -1")
    spark.sql(f"""
        UPDATE {target}
        SET valid_to = NULL, is_current = true, is_deleted = false, loaded_at = current_timestamp()
        WHERE valid_to >= DATE'{day}'
    """)


def check_history(target, key, code):
    """Versions of one code never overlap, and only the last one can be open."""
    history = spark.table(target)
    assert history.count() == history.select(key).distinct().count(), f"{target}: repeated key"
    in_time = Window.partitionBy(code).orderBy("valid_from")
    wrong = history.withColumn("next_from", F.lead("valid_from").over(in_time)).where("""
        valid_to <= valid_from OR is_current <> (valid_to IS NULL) OR (is_current AND is_deleted)
        OR (next_from IS NOT NULL AND (valid_to IS NULL OR valid_to > next_from))
    """).count()
    assert wrong == 0, f"{target}: {wrong} versions with wrong dates"


def update_history(table, key, code, attributes, snapshots, unknown):
    """Bring an SCD2 table up to date with all lists in `snapshots`."""
    target = f"{GOLD}.{table}"
    columns = ", ".join([code, *attributes])
    lists = {r.snapshot_date: r for r in snapshots.groupBy("snapshot_date").agg(
        F.count("*").alias("rows"),
        F.countDistinct(code).alias("codes"),
        F.expr(f"string(bit_xor(xxhash64(to_json(struct({columns})))))").alias("content"),
    ).collect()}
    exists = spark.catalog.tableExists(target)
    used = read_log(table) if exists else {}
    new = [day for day in sorted(lists) if used.get(day, (0, None))[1] != lists[day].content]
    if not new:
        print(f"{table}: no new list")
        return

    # All checks come before the first change.
    to_compare = [day for day in sorted(lists) if day >= new[0]]
    for day in to_compare:
        r = lists[day]
        if r.rows != r.codes:
            raise ValueError(f"{table}: list of {day} has a repeated or empty {code}")
        before = [lists[d].rows for d in sorted(lists) if d < day]
        if before and r.rows < 0.9 * before[-1]:
            raise ValueError(f"{table}: list of {day} has {r.rows} rows, the one before it {before[-1]}")
    snapshots.createOrReplaceTempView("snapshots")

    if not exists or new[0] == min(lists):       # nothing older is left: start with the first list
        first = snapshots.where(F.col("snapshot_date") == min(lists)).select(
            F.xxhash64(code, F.to_date(F.lit(FIRST_DAY))).alias(key),
            code, *attributes,
            F.to_date(F.lit(FIRST_DAY)).alias("valid_from"),
            F.lit(None).cast("date").alias("valid_to"),
            F.lit(True).alias("is_current"),
            F.lit(False).alias("is_deleted"),
        )
        save(with_unknown(first, key, valid_from=FIRST_DAY, is_current=True, is_deleted=False, **unknown), table)
        to_compare = [day for day in sorted(lists) if day > min(lists)]
    else:
        go_back_to(target, key, new[0])

    is_changed = "NOT (" + " AND ".join(f"t.{c} <=> s.{c}" for c in attributes) + ")"
    for day in to_compare:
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

    check_history(target, key, code)
    write_log(table, {day: (lists[day].rows, lists[day].content) for day in lists if day >= new[0]})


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
# MAGIC ### Lines that ended before our first list
# MAGIC
# MAGIC Our first list of lines is from 27 December 2026, so SCD2 cannot know a line that ended before
# MAGIC it. This small table is written by hand. It holds the change of August 2026, when long lines to
# MAGIC Kadıköy were withdrawn or replaced by lines to the metro.
# MAGIC
# MAGIC - Codes, routes and replacements: news reports of 1 August 2026
# MAGIC   ([NTV](https://www.ntv.com.tr/turkiye/galeri-istanbulda-milyonlari-etkileyecek-karar-cikti-kadikoyde-13-iett-hattinin-son-duragi-degisti-bazi-hatlar-kaldirildi-1735515)).
# MAGIC   We have not read the announcement of IETT itself.
# MAGIC - `ended_on`, the first day without the line: 3 August is the announced day. For `18` and `18M`
# MAGIC   it is 8 August, taken from the trips.
# MAGIC - "Replaced" does not mean "the same route": the new lines go to the metro, not to Kadıköy.

# COMMAND ----------

dim_route_change = spark.createDataFrame(
    [
        ("14", "YENİDOĞAN / ÜMRANİYE - KADIKÖY", "2026-08-03", None),
        ("14AK", "ALEMDAĞ - ZİVERBEY / KADIKÖY", "2026-08-03", None),
        ("14ÇK", "ŞAHİNBEY - KADIKÖY", "2026-08-03", None),
        ("16", "PENDİK - KADIKÖY", "2026-08-03", None),
        ("16S", "SABİHA GÖKÇEN H.L. - UZUNÇAYIR / HAREM", "2026-08-03", None),
        ("9K", "ATATÜRK MAH. / TAŞDELEN - KADIKÖY", "2026-08-03", None),
        ("10B", "BOSTANCI - KADIKÖY", "2026-08-03", None),
        ("10G", "ÜMRANİYE / ESATPAŞA - KADIKÖY", "2026-08-03", None),
        ("19ES", "ESENŞEHİR - KADIKÖY", "2026-08-03", None),
        ("18A", "SULTANBEYLİ - ACIBADEM METRO / HAREM", "2026-08-03", None),
        ("18Ü", "SULTANBEYLİ - ÜSKÜDAR", "2026-08-03", None),
        ("18V", "VEYSEL KARANİ / SAMANDIRA - KADIKÖY", "2026-08-03", "SM15"),
        ("18F", "VEYSEL KARANİ / FATİH MAH. - KADIKÖY", "2026-08-03", "SM15"),
        ("18E", "YENİDOĞAN / SAMANDIRA - KADIKÖY", "2026-08-03", "SM16"),
        ("18Y", "YENİDOĞAN / SAMANDIRA - ÜSKÜDAR", "2026-08-03", "SM17"),
        ("18", "SULTANBEYLİ - UZUNÇAYIR / ÜSKÜDAR", "2026-08-08", "SM18"),
        ("18M", "SULTANBEYLİ MİMARSİNAN - HAREM", "2026-08-08", "SM19"),
    ],
    "route_code STRING, route_name STRING, ended_on STRING, replaced_by STRING",
).withColumn("ended_on", F.to_date("ended_on"))
save(dim_route_change, "dim_route_change")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Route patterns and their stops
# MAGIC
# MAGIC A pattern has many stops and a stop has many patterns, so a bridge table connects them.
# MAGIC `dim_route_pattern` is built after the fact table, because it also holds the patterns that only
# MAGIC the trips know.

# COMMAND ----------

def last_version(table, key, code):
    """The newest version of each code, also if it left the list."""
    order = Window.partitionBy(code).orderBy(F.col("valid_from").desc())
    return (
        spark.table(f"{GOLD}.{table}")
        .withColumn("age", F.row_number().over(order)).where("age = 1")
        .select(code, key)
    )


pattern_stops = (
    newest_pattern_stops()
    .join(last_version("dim_stop_history", "stop_key", "stop_code"), "stop_code", "left")
    .select(
        key_of("route_pattern_code").alias("pattern_key"),
        "stop_sequence",
        F.coalesce("stop_key", F.lit(-1)).alias("stop_key"),
        "stop_code",                    # stays readable if the stop is in no list
    )
)
save(pattern_stops, "bridge_pattern_stop")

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
    """A fingerprint of all versions of the lines: it changes only when a version changes."""
    return str(spark.table(f"{GOLD}.dim_route_history")
               .agg(F.expr("bit_xor(xxhash64(route_key, valid_from, valid_to))")).first()[0])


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
    in_silver = read_log("silver")
    old_versions = [day for day in days_with_old_versions() if day not in plan and day in in_silver]
    plan.update({day: in_silver[day] for day in old_versions})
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
start_load("gold", list(plan))
replace_days(fact_trip, f"{GOLD}.fact_trip", "service_date_key", days, FULL_RELOAD)
if read_fact_state() != history_state():
    spark.sql(f"ALTER TABLE {GOLD}.fact_trip SET TBLPROPERTIES ('transit.route_history_state' = '{history_state()}')")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Route patterns
# MAGIC
# MAGIC One row for every pattern in the trips or in GTFS; join it to the fact table on
# MAGIC `route_pattern_code`. `has_stops` is false for patterns that are newer than the GTFS files, and
# MAGIC for trips that run only a part of a pattern, such as `97_G_D7817( 59 - 85 )`.
# MAGIC
# MAGIC `is_round_trip` means that the first and the last stop are less than 500 metres apart. The limit
# MAGIC is our own assumption. Such a trip counts as one direction (G) in the source, but it goes there
# MAGIC and back.

# COMMAND ----------

ROUND_TRIP_METRES = 500

stops_of_pattern = (
    newest_pattern_stops()
    .join(
        spark.table(f"{GOLD}.dim_stop_history").join(
            last_version("dim_stop_history", "stop_key", "stop_code").select("stop_key"), "stop_key"
        ).select("stop_code", "stop_name", "longitude", "latitude"),
        "stop_code", "left",
    )
    .withColumn("stop", F.struct("stop_name", F.radians("longitude").alias("x"), F.radians("latitude").alias("y")))
    .groupBy("route_pattern_code")
    .agg(
        F.count("*").alias("stop_count"),
        F.min_by("stop", "stop_sequence").alias("first_stop"),
        F.max_by("stop", "stop_sequence").alias("last_stop"),
    )
)
route_of_archive_code = spark.table(f"{GOLD}.dim_route_history").where("route_key <> -1").select(
    F.translate("route_code", "Ş", "S").alias("archive_code"), "route_code"
).distinct()

dim_route_pattern = (
    spark.table(f"{GOLD}.fact_trip").select("route_pattern_code")
    .union(stops_of_pattern.select("route_pattern_code"))
    .where("route_pattern_code IS NOT NULL").distinct()
    .join(stops_of_pattern, "route_pattern_code", "left")
    .withColumn("archive_code", F.regexp_extract("route_pattern_code", r"^(.*)_[DG]_D", 1))
    .join(F.broadcast(route_of_archive_code), "archive_code", "left")
    .select(
        key_of("route_pattern_code").alias("pattern_key"),
        "route_pattern_code",
        F.coalesce("route_code", F.nullif("archive_code", F.lit(""))).alias("route_code"),
        F.nullif(F.regexp_extract("route_pattern_code", r"_([DG])_D", 1), F.lit("")).alias("direction"),
        F.col("first_stop.stop_name").alias("first_stop_name"),
        F.col("last_stop.stop_name").alias("last_stop_name"),
        F.coalesce("stop_count", F.lit(0)).alias("stop_count"),
        F.col("stop_count").isNotNull().alias("has_stops"),
        F.expr(f"""
            6371000 * sqrt(pow(last_stop.y - first_stop.y, 2)
                           + pow((last_stop.x - first_stop.x) * cos(first_stop.y), 2))
            < {ROUND_TRIP_METRES}
        """).alias("is_round_trip"),
    )
)
save(dim_route_pattern, "dim_route_pattern")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Report views
# MAGIC
# MAGIC The views show only finished days. While a day is loaded again, or after a failed check, it is
# MAGIC not in the reports; `report_load_status` then says "Not finished".
# MAGIC
# MAGIC Both views have the same measures. Only the size of the group is different: a whole day or
# MAGIC one planned hour. New measures are added once, here; the fact table does not have to change.
# MAGIC
# MAGIC | Indicator | Rule |
# MAGIC |---|---|
# MAGIC | Late | left more than 5 minutes after the first plan |
# MAGIC | Early | left more than 1 minute before the first plan |
# MAGIC | Rescheduled | the first plan and the rescheduled time are different; share of all planned trips |
# MAGIC | Cancelled | status code `I`; share of all planned trips |
# MAGIC | Coverage | share of planned trips with a usable departure time |
# MAGIC
# MAGIC Late and early percentages are `NULL` ("no information") when coverage is below 80%. A route
# MAGIC without records must never look punctual. The counts are always shown.
# MAGIC `route_note` says what happened to a line that ended before our first list, for example
# MAGIC "Replaced by SM15 on 2026-08-03"; it is empty for all other lines.
# MAGIC The 1 minute and 80% limits are our own assumption. So is the meaning of code `I`: IETT does not
# MAGIC explain it, but 99% of these trips have no departure time.

# COMMAND ----------

def percent(condition, total):
    return f"round(100 * try_divide(count_if({condition}), {total}), 1)"


def percent_if_covered(condition):
    return f"CASE WHEN {COVERED} THEN {percent(condition, 'count_if(is_measured)')} END"


COVERED = "count_if(is_measured) >= 0.8 * count(*)"
LATE = "is_measured AND start_delay_seconds > 300"
EARLY = "is_measured AND start_delay_seconds < -60"
CANCELLED = "status_key = 2"        # code I in dim_trip_status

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
       count_if({CANCELLED})                             AS cancelled_trips,
       {percent(CANCELLED, "count(*)")}                  AS cancelled_percent,

       round(min(start_delay_seconds)    FILTER (WHERE is_measured) / 60, 1) AS min_delay_minutes,
       round(median(start_delay_seconds) FILTER (WHERE is_measured) / 60, 1) AS median_delay_minutes,
       round(avg(start_delay_seconds)    FILTER (WHERE is_measured) / 60, 1) AS avg_delay_minutes,
       round(max(start_delay_seconds)    FILTER (WHERE is_measured) / 60, 1) AS max_delay_minutes,
       round(avg(duration_seconds) FILTER (WHERE NOT has_doubtful_duration) / 60, 1)
                                                         AS avg_duration_minutes
"""


FINISHED = f"JOIN {LOAD_LOG} l ON l.service_date = d.full_date AND l.layer = 'gold' AND l.version IS NOT NULL"


def report_query(group_columns, only_finished=True):
    return f"""
    WITH trip AS (
        SELECT d.full_date AS service_date,
               coalesce(c.route_name, r.route_name) AS route_name,  -- the name on that day
               CASE WHEN c.replaced_by IS NOT NULL
                    THEN concat('Replaced by ', c.replaced_by, ' on ', c.ended_on)
                    WHEN c.route_code IS NOT NULL
                    THEN concat('Withdrawn on ', c.ended_on) END AS route_note,
               to_date(f.first_planned_start_at) AS planned_date,   -- after midnight: the next day
               f.*,
               f.start_delay_seconds IS NOT NULL AND NOT f.has_doubtful_start AS is_measured
        FROM {GOLD}.fact_trip f
        JOIN {GOLD}.dim_date  d ON d.date_key  = f.service_date_key
        {FINISHED if only_finished else ""}
        JOIN {GOLD}.dim_route_history r ON r.route_key = f.route_key
        LEFT JOIN {GOLD}.dim_route_change c ON c.route_code = f.route_code AND f.route_key = -1
    )
    SELECT {group_columns}, {MEASURES}
    FROM trip
    GROUP BY {group_columns}
    """


REPORTS = {
    "report_route_daily": "service_date, route_code, route_name, route_note, direction",
    "report_route_hourly": "service_date, route_code, route_name, route_note, direction, planned_date, planned_hour",
}
for name, group_columns in REPORTS.items():
    spark.sql(f"CREATE OR REPLACE VIEW {GOLD}.{name} AS {report_query(group_columns)}")

# COMMAND ----------

# MAGIC %md
# MAGIC A day without data must be visible too, not just absent.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.report_load_status AS
WITH calendar AS (
    -- Until yesterday in Istanbul (always UTC+3). Counted from the seconds since 1970, because a view
    -- mixes the time zone of the session that made it with the one of the session that reads it.
    SELECT explode(sequence(min(service_date), greatest(max(service_date), date_sub(
               date_from_unix_date(int(floor((unix_seconds(current_timestamp()) + 3 * 3600) / 86400))), 1))
           )) AS service_date
    FROM {LOAD_LOG} WHERE layer = 'bronze'
),
layers AS (
    SELECT service_date,
           max(trips)   FILTER (WHERE layer = 'bronze') AS bronze_trips,
           max(trips)   FILTER (WHERE layer = 'silver') AS silver_trips,
           max(trips)   FILTER (WHERE layer = 'gold')   AS gold_trips,
           max(version) FILTER (WHERE layer = 'bronze') AS bronze_version,
           max(version) FILTER (WHERE layer = 'silver') AS silver_version,
           max(version) FILTER (WHERE layer = 'gold')   AS gold_version,
           count_if(layer = 'held_back') > 0            AS is_held_back
    FROM {LOAD_LOG}
    GROUP BY service_date
)
SELECT c.service_date, bronze_trips, silver_trips, gold_trips,
       CASE WHEN bronze_trips IS NULL THEN 'No data'
            WHEN bronze_version = silver_version AND bronze_version = gold_version
                THEN if(is_held_back, 'Loaded, new file held back', 'Loaded')
            ELSE 'Not finished' END AS status
FROM calendar c
LEFT JOIN layers l ON l.service_date = c.service_date
""")
display(spark.table(f"{GOLD}.report_load_status").orderBy(F.col("service_date").desc()).limit(31))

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

# The hand-written table must fit the data: one row per code, and no trip after the end.
changes = spark.table(f"{GOLD}.dim_route_change")
assert changes.count() == changes.select("route_code").distinct().count(), "dim_route_change: repeated code"
known_codes = spark.table(f"{GOLD}.dim_route_history").select(F.col("route_code").alias("replaced_by"))
assert changes.where("replaced_by IS NOT NULL").join(known_codes, "replaced_by", "left_anti").count() == 0, \
    "dim_route_change: a new code is not in dim_route_history"
trips_after_end = fact.join(F.broadcast(changes), "route_code").where(
    "service_date_key >= CAST(date_format(ended_on, 'yyyyMMdd') AS INT)"
).count()
assert trips_after_end == 0, f"dim_route_change: {trips_after_end} trips after the end of their line"

if days:
    not_exact = with_route_version(
        new_trips.select(
            F.to_date(F.col("service_date_key").cast("string"), "yyyyMMdd").alias("service_date"), "route_code"
        )
    ).where("NOT is_exact_version").count()
    if not_exact:
        print(f"WARNING: {not_exact} trips ran on a day when their line was not in the list")

patterns = spark.table(f"{GOLD}.dim_route_pattern")
assert patterns.count() == patterns.select("pattern_key").distinct().count(), "dim_route_pattern: repeated key"
bridge = spark.table(f"{GOLD}.bridge_pattern_stop")
assert bridge.join(patterns, "pattern_key", "left_anti").count() == 0, "a pattern stop has no pattern"
assert bridge.count() == bridge.select("pattern_key", "stop_sequence").distinct().count(), "bridge_pattern_stop: repeated stop"
without_stop = bridge.where("stop_key = -1").select("stop_code").distinct().count()
if without_stop:
    print(f"WARNING: {without_stop} stops of the patterns are not in our stop lists")
covered = fact.join(F.broadcast(patterns.where("has_stops")), "route_pattern_code", "left_semi").count()
print(f"Trips with a known stop order: {100 * covered / fact.count():.1f}%")

if is_test_week_loaded(plan):
    week = fact.where("service_date_key BETWEEN 20261219 AND 20261225")
    assert week.count() == 358531, "test week: unexpected number of trips"
    assert week.where("route_key = -1").count() == 33, "unexpected number of unknown routes"
    assert week.where("vehicle_key = -1").count() == 3780, "unexpected number of missing vehicles"

    # Both reports must give the test week totals calculated from the raw files, outside Databricks.
    # These days are not finished yet, so the queries of the views are used without that filter.
    expected = {
        "planned_trips": 358531, "measured_trips": 329819, "late_trips": 34297,
        "early_trips": 13098, "rescheduled_trips": 43005, "cancelled_trips": 14099,
    }
    for view, group_columns in REPORTS.items():
        report = spark.sql(report_query(group_columns, only_finished=False)).where("service_date BETWEEN '2026-12-19' AND '2026-12-25'")
        totals = report.agg(*[F.sum(c).alias(c) for c in expected]).first().asDict()
        assert totals == expected, f"{view}: {totals}"
        assert report.where("NOT has_enough_data AND late_percent IS NOT NULL").count() == 0
        print(view, totals)

    row = (
        spark.sql(report_query(REPORTS["report_route_daily"], only_finished=False))
        .where("service_date = '2026-12-25' AND route_code = '146T' AND direction = 'D'")
        .first()
    )
    assert (row["planned_trips"], row["measured_trips"], row["late_trips"]) == (71, 69, 34)

write_log("gold", plan)     # only now the days count as finished, and the reports show them
print("All checks passed")
