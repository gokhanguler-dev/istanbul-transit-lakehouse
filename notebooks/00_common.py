# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Common
# MAGIC
# MAGIC Shared settings and functions. The other notebooks start with `%run ./00_common`; this
# MAGIC notebook does not have to be run on its own.
# MAGIC
# MAGIC The table `load_log` says how far each day has come:
# MAGIC
# MAGIC | Column | Meaning |
# MAGIC |---|---|
# MAGIC | `service_date`, `layer` | one row for each day in `bronze`, `silver` and `gold` |
# MAGIC | `trips` | trips written for that day |
# MAGIC | `version` | the Bronze load this layer was built from; empty while the day is not finished |
# MAGIC
# MAGIC A layer is up to date for a day when its `version` is the same as in the layer below.
# MAGIC
# MAGIC 1. `start_load` empties the version of the days, in this layer and in the layers above it.
# MAGIC 2. The data is written and checked.
# MAGIC 3. `write_log` fills in the version.
# MAGIC
# MAGIC So a run that stops halfway, or fails a check, is always repeated the next time.
# MAGIC The table also remembers which lists of lines and stops the history (SCD2) has used.

# COMMAND ----------

from datetime import date, datetime, timedelta, timezone
from statistics import median
from zoneinfo import ZoneInfo

from pyspark.sql import Window, functions as F

SCHEMA = "workspace.istanbul_transit"
LANDING = "/Volumes/workspace/istanbul_transit/landing"
LOAD_LOG = f"{SCHEMA}.load_log"
LAYERS = ["bronze", "silver", "gold"]

# All times in Silver and Gold are Istanbul local time.
spark.conf.set("spark.sql.session.timeZone", "Europe/Istanbul")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.landing")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {LOAD_LOG} (
        service_date DATE, layer STRING, trips BIGINT, version STRING, logged_at TIMESTAMP
    )
""")

# COMMAND ----------

def read_log(layer):
    """{day: (trips, version)} for the finished days of one layer."""
    rows = spark.table(LOAD_LOG).where((F.col("layer") == layer) & F.col("version").isNotNull()).collect()
    return {r.service_date: (r.trips, r.version) for r in rows}


def start_load(layer, days):
    """Mark days as not finished, in this layer and in every layer above it."""
    if not days:
        return
    layers = ", ".join(f"'{name}'" for name in LAYERS[LAYERS.index(layer):])
    day_list = ", ".join(f"DATE'{day}'" for day in days)
    spark.sql(f"""
        UPDATE {LOAD_LOG} SET version = NULL, logged_at = current_timestamp()
        WHERE layer IN ({layers}) AND service_date IN ({day_list}) AND version IS NOT NULL
    """)


def write_log(layer, plan):
    """Mark days as finished in one layer. Call this after the last check."""
    if not plan:
        return
    rows = [(day, layer, trips, version) for day, (trips, version) in plan.items()]
    (
        spark.createDataFrame(rows, "service_date DATE, layer STRING, trips BIGINT, version STRING")
        .withColumn("logged_at", F.current_timestamp())
        .createOrReplaceTempView("log_changes")
    )
    spark.sql(f"""
        MERGE INTO {LOAD_LOG} AS t
        USING log_changes AS s
           ON t.service_date = s.service_date AND t.layer = s.layer
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def missing_days():
    """Days from the first loaded day until yesterday that are not in Bronze."""
    days = sorted(read_log("bronze"))
    if not days:
        return []
    yesterday = datetime.now(ZoneInfo("Europe/Istanbul")).date() - timedelta(days=1)
    every_day = {days[0] + timedelta(days=n) for n in range((yesterday - days[0]).days + 1)}
    return sorted(every_day - set(days))

# COMMAND ----------

def plan_load(layer, target, full_reload=False):
    """Days whose version in this layer is not the version in the layer below."""
    below = LAYERS[LAYERS.index(layer) - 1]
    source, bronze = read_log(below), read_log("bronze")
    waiting = [str(day) for day in sorted(bronze) if source.get(day) != bronze[day]]
    if waiting:
        print(f"WARNING: not finished in {below}, so not loaded here:", waiting)
        source = {day: value for day, value in source.items() if value == bronze.get(day)}
    done = {} if full_reload or not spark.catalog.tableExists(target) else read_log(layer)
    plan = {day: source[day] for day in sorted(source) if done.get(day, (0, None))[1] != source[day][1]}
    print("Days to load:", [str(day) for day in plan] or "nothing")
    return plan


def check_before_write(df, plan, day="service_date"):
    """Stop before writing if a day does not have exactly the trips that Bronze has."""
    found = {
        r[0]: (r.trips, r.unique_trips)
        for r in df.groupBy(day)
        .agg(F.count("*").alias("trips"), F.countDistinct("trip_id").alias("unique_trips"))
        .collect()
    }
    problems = [
        f"{d}: Bronze has {trips} trips, now {found.get(d, (0, 0))[0]} rows and {found.get(d, (0, 0))[1]} trips"
        for d, (trips, _) in plan.items()
        if found.get(d) != (trips, trips)
    ]
    if problems:
        raise ValueError("NOTHING WAS WRITTEN. " + "; ".join(problems))


def replace_days(df, target, day, days, full_reload=False):
    """Replace whole days in one step; other days are not read or changed.

    The source always gives a complete day, so there is no need to match trip by trip (MERGE).
    Delta also refuses the write if a row belongs to a day that is not in the list.
    """
    if full_reload or not spark.catalog.tableExists(target):
        writer = df.write.mode("overwrite").option("overwriteSchema", True)
    elif days:
        day_list = ", ".join(f"'{d}'" for d in days)
        writer = df.write.mode("overwrite").option("replaceWhere", f"{day} IN ({day_list})")
    else:
        print(target, "has no new day")
        return
    writer.saveAsTable(target)
    if [day] != spark.sql(f"DESCRIBE DETAIL {target}").first()["clusteringColumns"]:
        spark.sql(f"ALTER TABLE {target} CLUSTER BY ({day})")
    print(target, len(days), "days written,", spark.table(target).count(), "rows in total")

# COMMAND ----------

# The test week was counted in the raw files, outside Databricks. Its numbers must never change.
TEST_WEEK = [date(2026, 12, 19) + timedelta(days=n) for n in range(7)]


def is_test_week_loaded(plan):
    """The test week is checked again only when one of its days was written in this run."""
    is_loaded = any(day in plan for day in TEST_WEEK)
    if not is_loaded:
        print("Test week was not written in this run, so it is not checked again")
    return is_loaded
