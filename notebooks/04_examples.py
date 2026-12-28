# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Example questions
# MAGIC
# MAGIC These queries only read the report views. They are not part of the daily job, so they do not
# MAGIC cost anything when nobody looks at them. Always keep a filter on `service_date`: without it a
# MAGIC query reads all years.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The week at a glance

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
# MAGIC WHERE r.service_date BETWEEN '2026-12-19' AND '2026-12-25'
# MAGIC GROUP BY r.service_date, d.day_name
# MAGIC ORDER BY r.service_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. One passenger question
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
# MAGIC   AND service_date BETWEEN '2026-12-19' AND '2026-12-25'
# MAGIC GROUP BY service_date, direction
# MAGIC ORDER BY direction, service_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Where we must say "no information"

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT route_code, route_name, direction, count(*) AS days_without_information,
# MAGIC        sum(planned_trips) AS planned_trips, sum(measured_trips) AS measured_trips
# MAGIC FROM workspace.istanbul_transit.report_route_daily
# MAGIC WHERE NOT has_enough_data AND service_date BETWEEN '2026-12-19' AND '2026-12-25'
# MAGIC GROUP BY route_code, route_name, direction
# MAGIC ORDER BY planned_trips DESC
# MAGIC LIMIT 20
