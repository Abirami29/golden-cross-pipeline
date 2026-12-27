# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: monthly stock summary and daily crossover signals
# MAGIC Use the same catalog, schema, and prefix as Silver. This notebook rebuilds two managed
# MAGIC Delta tables from all current Silver rows. It never reads quarantine.
# MAGIC - `<prefix>_gold_monthly`: one row per source, ticker, interval, and month.
# MAGIC - `<prefix>_gold_crossovers`: one row per golden cross or death cross.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_lab",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
import json
import re

from stock_rules import crossovers_sql, monthly_sql

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver, gold, crossovers = (table(s) for s in ("silver", "gold_monthly", "gold_crossovers"))
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Aggregate the available sessions
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------
spark.sql(f"CREATE OR REPLACE TABLE {gold} USING DELTA AS {monthly_sql(silver)}")

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == spark.table(silver).count(), "Gold session counts do not reconcile to Silver."
print(f"Gold contains {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Find the crossovers
# MAGIC `sma_50` and `sma_200` are the average close over the last 50 and 200 accepted sessions.
# MAGIC - **Golden cross:** `sma_50` was at or below `sma_200` on the previous session and is above it now.
# MAGIC - **Death cross:** `sma_50` was at or above `sma_200` on the previous session and is below it now.
# MAGIC
# MAGIC The calculation reads daily Silver bars, not the monthly table. Each run replaces the whole table,
# MAGIC so an unchanged Silver gives the same rows. With no events the table is still published, empty.

# COMMAND ----------
spark.sql(f"CREATE OR REPLACE TABLE {crossovers} USING DELTA AS {crossovers_sql(silver)}")

events = spark.table(crossovers)
event_count = events.count()
print(f"Crossover events: {event_count}")
display(events.orderBy("source", "symbol", "bar_date"))

# COMMAND ----------
dbutils.notebook.exit(json.dumps({
    "monthly_rows": summary.count(), "sessions": covered, "crossover_events": event_count,
}))
