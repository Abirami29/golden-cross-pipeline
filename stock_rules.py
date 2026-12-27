"""Validation and Gold calculations, shared by the notebooks and the inline checks.

Silver, Gold and evidence_checks.py all import from here, so the inline checks exercise
exactly the code that produced the published tables.
"""

from pyspark.sql import functions as F, Window

PRICES = ("open", "high", "low", "close", "volume")
KEY = ("source", "symbol", "bar_interval", "bar_date")
COLUMNS = (*KEY, *PRICES)
WEEKDAY_ONLY_SYMBOLS = ("AAPL", "MSFT", "NVDA")

_BAR_SCHEMA = "array<struct<date:string,open:double,high:double,low:double,close:double,volume:double>>"
_FINITE = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in PRICES)

# Baseline OHLCV rule from the lab. Also used as the Delta CHECK constraint on Silver.
VALID_OHLCV = f"""
  {_FINITE}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""


def parse_snapshots(batch):
    """Turn Bronze snapshots (one JSON array per ticker) into one row per daily bar."""
    return (
        batch.withColumn("record", F.explode_outer(F.from_json("payload", _BAR_SCHEMA)))
        .select("source", "symbol", "bar_interval", "requested_from", "requested_to_exclusive",
                F.col("record").isNull().alias("missing_record"),
                F.col("record.date").alias("raw_date"),
                *(F.col(f"record.{name}").alias(name) for name in PRICES))
        .withColumn("bar_date", F.expr("try_cast(raw_date AS DATE)"))
    )


def _yahoo_daily():
    return (F.col("source") == "yahoo") & (F.col("bar_interval") == "1d")


def classify_bars(bars):
    """Add `reject_reason` to each distinct bar. NULL means accepted.

    A WHEN chain stops at the first match, so every rejected row gets exactly one reason:
      1. baseline row checks  2. weekend_session  3. fractional_volume
    Conflicts are then detected only among the bars that passed all three.
    """
    weekend = (_yahoo_daily() & F.col("symbol").isin(*WEEKDAY_ONLY_SYMBOLS)
               & F.dayofweek("bar_date").isin(1, 7))  # 1 = Sunday, 7 = Saturday
    fractional = _yahoo_daily() & (F.col("volume") % 1 != 0)

    classified = bars.dropDuplicates().withColumn(
        "reject_reason",
        F.when(F.col("missing_record"), F.lit("missing_or_unparseable_record"))
         .when(~F.coalesce(F.expr("""
             raw_date = CAST(bar_date AS STRING)
             AND bar_date >= CAST(requested_from AS DATE)
             AND bar_date < CAST(requested_to_exclusive AS DATE)
         """), F.lit(False)), F.lit("invalid_session_date"))
         .when(~F.coalesce(F.expr(VALID_OHLCV), F.lit(False)), F.lit("invalid_ohlcv"))
         .when(weekend, F.lit("weekend_session"))
         .when(fractional, F.lit("fractional_volume"))
    )
    return classified.withColumn(
        "valid_versions",
        F.sum(F.col("reject_reason").isNull().cast("int")).over(Window.partitionBy(*KEY)),
    ).withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("valid_versions") > 1),
               F.lit("conflicting_bar_key")).otherwise(F.col("reject_reason"))
    )


def accepted_bars(classified):
    return classified.where("reject_reason IS NULL").select(*COLUMNS)


def rejected_bars(classified, batch_id):
    return classified.where("reject_reason IS NOT NULL").select(
        *COLUMNS, "raw_date", "reject_reason", F.lit(batch_id).alias("batch_id"))


def zero_volume_count(accepted):
    """Warning, not a rejection. Pass accepted bars, so conflicts are already removed."""
    return accepted.where(_yahoo_daily() & (F.col("volume") == 0)).count()


def monthly_sql(relation):
    """Monthly rollup from the lab, unchanged."""
    return f"""
WITH monthly AS (
  SELECT
    source, symbol, bar_interval, trunc(bar_date, 'MONTH') AS bar_month,
    min(bar_date) AS first_session, max(bar_date) AS last_session,
    count(*) AS observed_sessions,
    min_by(open, bar_date) AS first_open,
    max(high) AS period_high,
    min(low) AS period_low,
    min_by(close, bar_date) AS first_close,
    max_by(close, bar_date) AS last_close,
    sum(volume) AS total_volume
  FROM {relation}
  GROUP BY source, symbol, bar_interval, trunc(bar_date, 'MONTH')
)
SELECT *,
  CASE WHEN observed_sessions > 1
    THEN 100.0 * (last_close / first_close - 1.0)
  END AS close_change_pct
FROM monthly
"""


def daily_sma_sql(relation):
    """Every session with its averages, the previous session's averages, and any signal.

    Closes are averaged as decimals. With doubles, 50 and 200 identical closes can average to
    values that differ in the last bit, which would look like a crossover that never happened.
    An SMA is NULL until its window is full, and a comparison with NULL never signals, so the
    201st session is the first that can.
    """
    return f"""
WITH averages AS (
  SELECT
    source, symbol, bar_interval, bar_date, close,
    row_number() OVER series AS session_number,
    CASE WHEN row_number() OVER series >= 50 THEN
      avg(CAST(close AS DECIMAL(28, 10))) OVER last_50
    END AS sma_50,
    CASE WHEN row_number() OVER series >= 200 THEN
      avg(CAST(close AS DECIMAL(28, 10))) OVER last_200
    END AS sma_200
  FROM {relation}
  WINDOW
    series AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date),
    last_50 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
                ROWS BETWEEN 49 PRECEDING AND CURRENT ROW),
    last_200 AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date
                 ROWS BETWEEN 199 PRECEDING AND CURRENT ROW)
),
compared AS (
  SELECT *,
    lag(sma_50) OVER series AS previous_sma_50,
    lag(sma_200) OVER series AS previous_sma_200
  FROM averages
  WINDOW series AS (PARTITION BY source, symbol, bar_interval ORDER BY bar_date)
)
SELECT
  source, symbol, bar_interval, bar_date, session_number, close,
  CAST(previous_sma_50 AS DOUBLE) AS previous_sma_50,
  CAST(previous_sma_200 AS DOUBLE) AS previous_sma_200,
  CAST(sma_50 AS DOUBLE) AS sma_50,
  CAST(sma_200 AS DOUBLE) AS sma_200,
  CASE
    WHEN previous_sma_50 <= previous_sma_200 AND sma_50 > sma_200 THEN 'golden_cross'
    WHEN previous_sma_50 >= previous_sma_200 AND sma_50 < sma_200 THEN 'death_cross'
  END AS signal_type
FROM compared
"""


def crossovers_sql(relation):
    """One row per crossover event."""
    return f"""
SELECT source, symbol, bar_interval, bar_date, sma_50, sma_200, signal_type
FROM ({daily_sma_sql(relation)})
WHERE signal_type IS NOT NULL
"""
