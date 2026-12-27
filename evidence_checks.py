"""Checks that produce evidence.md. Called by run_pipeline.py after the pipeline has run.

Live checks read the published tables. Inline checks build a few rows by hand, pass them through
the same functions in stock_rules.py, and never write to a table. A failed check raises an
AssertionError, so a report only exists if every check passed.
"""

import json
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import functions as F

from stock_rules import (COLUMNS, KEY, accepted_bars, classify_bars, crossovers_sql, daily_sma_sql,
                         monthly_sql, parse_snapshots, rejected_bars, zero_volume_count)

SMA_COLUMNS = ("symbol", "bar_date", "session_number", "previous_sma_50", "previous_sma_200",
               "sma_50", "sma_200", "signal_type")


def table_name(target, suffix):
    return f"`{target['catalog']}`.`{target['schema']}`.`{target['prefix']}_{suffix}`"


def _cell(value):
    if value is None:
        return "NULL"
    if isinstance(value, float):
        return f"{value:.0f}" if value.is_integer() else f"{value:.6f}"
    return str(value)


def markdown_table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + " --- |" * len(headers)]
    lines += ["| " + " | ".join(_cell(value) for value in row) + " |" for row in rows]
    return "\n".join(lines)


def _show(df):
    return markdown_table(df.columns, df.collect())


# Replay ---------------------------------------------------------------------------------------

def table_contents(spark, target, batch_id):
    """Full contents of each published table, sorted, for comparing before and after replay."""
    tables = {
        "silver": spark.table(table_name(target, "silver")),
        "quarantine (this batch)": spark.table(table_name(target, "quarantine"))
                                        .where(F.col("batch_id") == batch_id),
        "gold_monthly": spark.table(table_name(target, "gold_monthly")),
        "gold_crossovers": spark.table(table_name(target, "gold_crossovers")),
    }
    return {name: sorted((tuple(row) for row in df.collect()), key=repr) for name, df in tables.items()}


def _replay_section(spark, target, before, after):
    rows = []
    for name in before:
        same = before[name] == after[name]
        rows.append((name, len(before[name]), len(after[name]), "yes" if same else "NO"))
        assert same, f"{name} changed after replay."
    duplicates = (spark.table(table_name(target, "silver")).groupBy(*KEY).count()
                  .where("count > 1").count())
    assert duplicates == 0, "Silver has duplicate bar keys."
    return "\n\n".join([
        markdown_table(("table", "rows before", "rows after", "every value identical"), rows),
        f"Duplicate bar keys in Silver after replay: **{duplicates}**",
    ])


# Live tables ----------------------------------------------------------------------------------

def _batch_section(spark, target, batch_id, silver_result):
    batch = spark.table(table_name(target, "bronze")).where(F.col("batch_id") == batch_id)
    silver = spark.table(table_name(target, "silver"))
    quarantine = spark.table(table_name(target, "quarantine")).where(F.col("batch_id") == batch_id)

    # Reclassify the Bronze batch. Its accepted rows must be exactly what Silver holds.
    expected = accepted_bars(classify_bars(parse_snapshots(batch)))
    published = silver.select(*COLUMNS)
    assert not expected.exceptAll(published).take(1) and not published.exceptAll(expected).take(1), \
        "Silver does not match this Bronze batch. Was the prefix used before?"

    counts = (silver.groupBy("symbol")
              .agg(F.count("*").alias("accepted_bars"), F.min("bar_date").alias("first_bar"),
                   F.max("bar_date").alias("last_bar")).orderBy("symbol"))
    too_short = [row["symbol"] for row in counts.collect() if row["accepted_bars"] < 201]
    assert not too_short, f"Fewer than 201 accepted bars: {too_short}"

    last_bars = silver.join(counts.select("symbol", "last_bar"), "symbol")
    sample = (last_bars.where("bar_date > date_sub(last_bar, 5)")
              .select("symbol", "bar_date", "close", "volume").orderBy("symbol", "bar_date"))
    rejects = quarantine.groupBy("reject_reason").count().orderBy("reject_reason")
    rejects_text = _show(rejects) if rejects.take(1) else "This batch has no rejected rows."
    return "\n\n".join([
        "Bronze snapshots for the batch:",
        _show(batch.select("symbol", "requested_from", "requested_to_exclusive", "fetched_at",
                           F.expr("substring(batch_id, 1, 12)").alias("batch_id_prefix"))
              .orderBy("symbol")),
        f"Silver reported processing batch `{silver_result['batch_id']}`. Reclassifying that Bronze "
        "batch gives exactly the rows in the published Silver table.",
        "Accepted daily bars in published Silver:", _show(counts),
        "Sample dates and volumes from published Silver:", _show(sample),
        "Quarantine by reason for this batch:", rejects_text,
        f"`zero_volume` warning count for this batch: **{silver_result['warnings']['zero_volume']}**",
    ])


def _monthly_section(spark, target):
    monthly = spark.table(table_name(target, "gold_monthly"))
    symbol = monthly.agg(F.min("symbol")).first()[0]
    # The month before the latest one, so that the month is complete.
    months = monthly.where(F.col("symbol") == symbol).orderBy(F.desc("bar_month")).take(2)
    gold = months[-1]
    silver = (spark.table(table_name(target, "silver"))
              .where((F.col("symbol") == symbol) & (F.trunc("bar_date", "month") == F.lit(gold["bar_month"])))
              .agg(F.count("*").alias("sessions"), F.sum("volume").alias("volume")).first())
    assert (gold["observed_sessions"], gold["total_volume"]) == (silver["sessions"], silver["volume"])
    return f"{symbol}, {gold['bar_month']:%B %Y}:\n\n" + markdown_table(
        ("source", "sessions", "volume"),
        [("Gold: observed_sessions, total_volume", gold["observed_sessions"], gold["total_volume"]),
         ("Silver: count(*), sum(volume)", silver["sessions"], silver["volume"])])


def _crossover_section(spark, target):
    published = spark.table(table_name(target, "gold_crossovers"))
    daily = spark.sql(daily_sma_sql(table_name(target, "silver")))
    events = daily.where("signal_type IS NOT NULL").select(*SMA_COLUMNS).orderBy("symbol", "bar_date")
    assert events.count() == published.count()
    found = {row["signal_type"] for row in published.select("signal_type").distinct().collect()}

    first_symbol = daily.agg(F.min("symbol")).first()[0]
    warm_up = (daily.where((F.col("symbol") == first_symbol) & F.col("session_number").between(199, 201))
               .select(*SMA_COLUMNS).orderBy("session_number"))
    warm_up_events = daily.where("session_number <= 200 AND signal_type IS NOT NULL").count()
    same_side = daily.where("(previous_sma_50 > previous_sma_200 AND sma_50 > sma_200) "
                            "OR (previous_sma_50 < previous_sma_200 AND sma_50 < sma_200)")
    same_side_rows = same_side.count()
    same_side_events = same_side.where("signal_type IS NOT NULL").count()
    assert warm_up_events == 0 and same_side_events == 0

    parts = ["Published crossover table:",
             _show(published.orderBy("symbol", "bar_date")) if found else "The table is published and empty.",
             "The same events with the previous session's averages:",
             _show(events) if found else "No events."]
    for signal in ("golden_cross", "death_cross"):
        parts.append(f"`{signal}` in the live run: "
                     + ("**yes**." if signal in found else "**no**. See the inline check in section 7."))
    parts += [f"Warm-up. {first_symbol} sessions 199 to 201 (200 is the first full `sma_200`, "
              "201 the first that can signal):", _show(warm_up),
              f"Events in sessions 1 to 200, all tickers: **{warm_up_events}**",
              f"Sessions strictly on the same side as the session before: {same_side_rows}. "
              f"Events among them: **{same_side_events}**"]
    return "\n\n".join(parts)


# Inline checks --------------------------------------------------------------------------------

def _bar(day, volume, close=101.0):
    return {"date": day, "open": 100.0, "high": 102.0, "low": 99.0, "close": close, "volume": volume}


def inline_silver_check(spark):
    """Hand-made AAPL bars, in Bronze format, through the real parser, rules and rollup."""
    cases = [  # 1 March 2025 is a Saturday.
        ("weekend, fractional volume", _bar("2025-03-01", 1200.5), "weekend_session"),
        ("weekend, whole volume", _bar("2025-03-02", 1200.0), "weekend_session"),
        ("weekend, negative volume (baseline runs first)", _bar("2025-03-08", -1.0), "invalid_ohlcv"),
        ("weekday, fractional volume", _bar("2025-03-03", 1200.5), "fractional_volume"),
        ("weekday, whole volume 1200.0", _bar("2025-03-04", 1200.0), None),
        ("weekday, zero volume", _bar("2025-03-05", 0.0), None),
        ("same key as below, fractional volume", _bar("2025-03-06", 900.5), "fractional_volume"),
        ("same key as above, whole volume (no conflict)", _bar("2025-03-06", 900.0), None),
        ("conflict, first version, zero volume", _bar("2025-03-07", 0.0), "conflicting_bar_key"),
        ("conflict, second version", _bar("2025-03-07", 500.0), "conflicting_bar_key"),
    ]
    bars = [bar for _, bar, _ in cases]
    bars.append(bars[4])  # exact duplicate, must collapse
    batch = spark.createDataFrame(
        [("inline_check", "yahoo", "AAPL", "1d", "2025-03-01", "2025-04-01", json.dumps(bars))],
        "batch_id string, source string, symbol string, bar_interval string, "
        "requested_from string, requested_to_exclusive string, payload string")
    classified = classify_bars(parse_snapshots(batch))
    accepted, rejected = accepted_bars(classified), rejected_bars(classified, "inline_check")

    actual = {}
    for row in classified.collect():
        actual.setdefault((row["raw_date"], row["volume"]), []).append(row["reject_reason"])
    rows = []
    for label, bar, expected in cases:
        reasons = actual[(bar["date"], bar["volume"])]
        assert reasons == [expected], f"{label}: expected {expected}, got {reasons}"
        rows.append((label, bar["date"], bar["volume"], expected or "accepted"))
    assert rejected.count() == 7 and accepted.count() == 3

    warnings = zero_volume_count(accepted)
    assert warnings == 1  # the conflicting zero-volume bar is not counted
    accepted.createOrReplaceTempView("inline_accepted_bars")
    month = spark.sql(monthly_sql("inline_accepted_bars")).first()
    accepted.where("volume = 0").createOrReplaceTempView("inline_zero_volume_bar")
    zero_only = spark.sql(monthly_sql("inline_zero_volume_bar")).first()
    assert (month["observed_sessions"], month["total_volume"]) == (3, 2100.0)
    assert (zero_only["observed_sessions"], zero_only["total_volume"]) == (1, 0.0)
    return "\n\n".join([
        markdown_table(("inline bar", "date", "volume", "result"), rows),
        f"`zero_volume` warning count: **{warnings}**. The conflicting zero-volume bar is not counted.",
        "Monthly rollup of the accepted inline bars:",
        markdown_table(("bars rolled up", "observed_sessions", "total_volume"),
                       [("all accepted inline bars", month["observed_sessions"], month["total_volume"]),
                        ("zero-volume bar alone", zero_only["observed_sessions"], zero_only["total_volume"])]),
    ])


def _weekdays(count):
    day, days = date(2024, 1, 1), []
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


def inline_crossover_check(spark):
    """Hand-made closing prices through the same SQL that builds the published table."""
    series = {  # symbol: (closes, expected {session_number: signal})
        "GOLDEN": ([100.0] * 200 + [110.0] * 3, {201: "golden_cross"}),
        "DEATH": ([100.0] * 200 + [90.0] * 3, {201: "death_cross"}),
        "FLAT": ([100.1] * 205, {}),           # equal averages never signal
        "WARMUP": ([100.0] * 199 + [110.0], {}),  # first full sma_200, nothing to compare with
    }
    days = _weekdays(max(len(closes) for closes, _ in series.values()))
    rows = [("inline", symbol, "1d", day, close)
            for symbol, (closes, _) in series.items() for day, close in zip(days, closes)]
    spark.createDataFrame(rows, "source string, symbol string, bar_interval string, bar_date date, close double"
                          ).createOrReplaceTempView("inline_closes")
    daily = spark.sql(daily_sma_sql("inline_closes"))
    actual = {}
    for row in daily.where("signal_type IS NOT NULL").collect():
        actual.setdefault(row["symbol"], {})[row["session_number"]] = row["signal_type"]
    for symbol, (_, expected) in series.items():
        assert actual.get(symbol, {}) == expected, f"{symbol}: expected {expected}, got {actual.get(symbol)}"
    assert spark.sql(crossovers_sql("inline_closes")).count() == 2
    return "\n\n".join([
        "Four made-up tickers. `GOLDEN` and `DEATH` close at 100 for 200 sessions, then at 110 or 90. "
        "`FLAT` closes at 100.1 throughout. `WARMUP` has only 200 sessions and jumps on the last.",
        _show(daily.where("session_number >= 199").select(*SMA_COLUMNS).orderBy("symbol", "session_number")),
        "Only the first session after each move signals. Sessions 202 and 203 stay on the same side and do "
        "not repeat it. `FLAT` and `WARMUP` emit nothing.",
    ])


# Report ---------------------------------------------------------------------------------------

def build_report(spark, settings, silver_options, batch_id, first_run, replay, before, after):
    parameters = {**settings, **silver_options, "batch_id": batch_id}
    settings_rows = [(name, f"`{value}`") for name, value in parameters.items()]
    settings_rows.append(("report written (UTC)", f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M}"))

    def outputs(results):
        return markdown_table(("notebook", "returned"),
                              [(name, f"`{json.dumps(result)}`") for name, result in results.items()])

    sections = [
        "# Evidence\n\nWritten by `run_pipeline` from its own run. Sections 1 to 5 read the live published "
        "tables. Sections 6 and 7 use inline rows that never touch those tables.",
        "## 1. Run settings\n\n" + markdown_table(("setting", "value"), settings_rows)
        + "\n\nThe `end` date is exclusive. Output of each stage, in run order:\n\n" + outputs(first_run),
        "## 2. Bronze batch, Silver bars, quarantine and warning\n\n"
        + _batch_section(spark, settings, batch_id, first_run["02_silver"]),
        "## 3. Gold monthly against Silver\n\n" + _monthly_section(spark, settings),
        "## 4. Crossovers\n\n" + _crossover_section(spark, settings),
        "## 5. Replay with the saved batch ID\n\nSilver and Gold ran again. Bronze did not, so Yahoo was "
        "not called.\n\n" + outputs(replay) + "\n\n" + _replay_section(spark, settings, before, after),
        "## 6. Inline check: Silver rules\n\n" + inline_silver_check(spark),
        "## 7. Inline check: crossovers\n\n" + inline_crossover_check(spark),
        "To rerun sections 6 and 7 alone, in a notebook in this folder:\n\n```python\n"
        "import evidence_checks as e\nprint(e.inline_silver_check(spark))\n"
        "print(e.inline_crossover_check(spark))\n```",
    ]
    return "\n\n".join(sections) + "\n"
