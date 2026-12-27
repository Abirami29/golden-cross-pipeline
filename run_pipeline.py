# Databricks notebook source
# MAGIC %md
# MAGIC # Run the stock pipeline: Bronze, then Silver, then Gold
# MAGIC This is the single entry point. Attach **Serverless** and click **Run all**.
# MAGIC
# MAGIC - Each stage gets the same `catalog`, `schema` and `prefix`.
# MAGIC - Bronze returns the `batch_id`, and this notebook passes it to Silver.
# MAGIC - `dbutils.notebook.run` raises an error if a stage fails, so later stages do not start.
# MAGIC - With `collect_evidence` set to `yes`, it then replays Silver and Gold without calling Yahoo,
# MAGIC   runs the inline checks, and writes `evidence.md` next to this notebook.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "golden_cross_hw",
    "symbols": "AAPL,MSFT,NVDA",
    "start": "2022-01-01",
    "end": "2026-12-24",
}.items():
    dbutils.widgets.text(name, default)
dbutils.widgets.dropdown("collect_evidence", "yes", ["yes", "no"])

# COMMAND ----------
import json

settings = {name: dbutils.widgets.get(name).strip()
            for name in ("catalog", "schema", "prefix", "symbols", "start", "end")}
target = {name: settings[name] for name in ("catalog", "schema", "prefix")}
silver_options = {"inject_bad_bar": "no", "run_storage_lab": "no"}
STAGE_TIMEOUT_SECONDS = 1800


def run_stage(notebook, arguments):
    print(f"{notebook}: started")
    result = json.loads(dbutils.notebook.run(f"./{notebook}", STAGE_TIMEOUT_SECONDS, arguments))
    print(f"{notebook}: {json.dumps(result)}")
    return result

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Bronze

# COMMAND ----------
bronze_result = run_stage("01_bronze", settings)
batch_id = bronze_result["batch_id"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Silver, using the batch ID from Bronze

# COMMAND ----------
silver_result = run_stage("02_silver", {**target, **silver_options, "batch_id": batch_id})
assert silver_result["batch_id"] == batch_id, "Silver processed a different batch."

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Gold

# COMMAND ----------
gold_result = run_stage("03_gold", target)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Evidence: replay the batch and run the checks
# MAGIC The replay runs Silver and Gold again with the saved batch ID. It does not run Bronze.

# COMMAND ----------
if dbutils.widgets.get("collect_evidence") == "yes":
    import evidence_checks as evidence

    before = evidence.table_contents(spark, target, batch_id)
    replay_results = {
        "02_silver": run_stage("02_silver", {**target, **silver_options, "batch_id": batch_id}),
        "03_gold": run_stage("03_gold", target),
    }
    after = evidence.table_contents(spark, target, batch_id)

    report = evidence.build_report(
        spark, settings, silver_options, batch_id,
        {"01_bronze": bronze_result, "02_silver": silver_result, "03_gold": gold_result},
        replay_results, before, after,
    )
    print(report)
    try:
        with open("evidence.md", "w") as f:
            f.write(report)
        print("Saved evidence.md next to this notebook.")
    except OSError as exc:
        print(f"Could not save evidence.md ({exc}). Copy the text above into a file with that name.")
