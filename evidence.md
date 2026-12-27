# Evidence

Written by `run_pipeline` from its own run. Sections 1 to 5 read the live published tables. Sections 6 and 7 use inline rows that never touch those tables.

## 1. Run settings

| setting | value |
| --- | --- |
| catalog | `workspace` |
| schema | `default` |
| prefix | `golden_cross_hw` |
| symbols | `AAPL,MSFT,NVDA` |
| start | `2022-01-01` |
| end | `2026-12-24` |
| inject_bad_bar | `no` |
| run_storage_lab | `no` |
| batch_id | `83efbc29643541900cf04d10ed6294acc08044a6bf25d6f55db4e102dfc1492b` |
| report written (UTC) | 2026-12-27 12:37 |

The `end` date is exclusive. Output of each stage, in run order:

| notebook | returned |
| --- | --- |
| 01_bronze | `{"batch_id": "83efbc29643541900cf04d10ed6294acc08044a6bf25d6f55db4e102dfc1492b", "snapshots": 3}` |
| 02_silver | `{"batch_id": "83efbc29643541900cf04d10ed6294acc08044a6bf25d6f55db4e102dfc1492b", "accepted": 3747, "rejected_by_reason": {}, "warnings": {"zero_volume": 0}}` |
| 03_gold | `{"monthly_rows": 180, "sessions": 3747, "crossover_events": 18}` |

## 2. Bronze batch, Silver bars, quarantine and warning

Bronze snapshots for the batch:

| symbol | requested_from | requested_to_exclusive | fetched_at | batch_id_prefix |
| --- | --- | --- | --- | --- |
| AAPL | 2022-01-01 | 2026-12-24 | 2026-12-27T12:34:48.242887+00:00 | 83efbc296435 |
| MSFT | 2022-01-01 | 2026-12-24 | 2026-12-27T12:34:48.242887+00:00 | 83efbc296435 |
| NVDA | 2022-01-01 | 2026-12-24 | 2026-12-27T12:34:48.242887+00:00 | 83efbc296435 |

Silver reported processing batch `83efbc29643541900cf04d10ed6294acc08044a6bf25d6f55db4e102dfc1492b`. Reclassifying that Bronze batch gives exactly the rows in the published Silver table.

Accepted daily bars in published Silver:

| symbol | accepted_bars | first_bar | last_bar |
| --- | --- | --- | --- |
| AAPL | 1249 | 2022-01-03 | 2026-12-23 |
| MSFT | 1249 | 2022-01-03 | 2026-12-23 |
| NVDA | 1249 | 2022-01-03 | 2026-12-23 |

Sample dates and volumes from published Silver:

| symbol | bar_date | close | volume |
| --- | --- | --- | --- |
| AAPL | 2026-12-21 | 342.010010 | 39083800 |
| AAPL | 2026-12-22 | 341.540009 | 32541400 |
| AAPL | 2026-12-23 | 342.429993 | 24436300 |
| MSFT | 2026-12-21 | 458.760010 | 28511900 |
| MSFT | 2026-12-22 | 458.910004 | 18197500 |
| MSFT | 2026-12-23 | 460.209991 | 12493000 |
| NVDA | 2026-12-21 | 141.440002 | 239648200 |
| NVDA | 2026-12-22 | 134.929993 | 206874000 |
| NVDA | 2026-12-23 | 140.809998 | 200314100 |

Quarantine by reason for this batch:

This batch has no rejected rows.

`zero_volume` warning count for this batch: **0**

## 3. Gold monthly against Silver

AAPL, November 2026:

| source | sessions | volume |
| --- | --- | --- |
| Gold: observed_sessions, total_volume | 20 | 1005355500 |
| Silver: count(*), sum(volume) | 20 | 1005355500 |

## 4. Crossovers

Published crossover table:

| source | symbol | bar_interval | bar_date | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 1d | 2023-03-23 | 148.340200 | 147.882600 | golden_cross |
| yahoo | AAPL | 1d | 2024-03-13 | 183.771199 | 183.870250 | death_cross |
| yahoo | AAPL | 1d | 2024-06-13 | 182.485400 | 182.282400 | golden_cross |
| yahoo | AAPL | 1d | 2025-04-07 | 228.194000 | 228.841850 | death_cross |
| yahoo | AAPL | 1d | 2025-09-15 | 221.588800 | 221.551850 | golden_cross |
| yahoo | MSFT | 1d | 2023-03-21 | 253.280801 | 252.503450 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-01 | 420.687401 | 420.828300 | death_cross |
| yahoo | MSFT | 1d | 2024-11-13 | 421.707201 | 421.481100 | golden_cross |
| yahoo | MSFT | 1d | 2024-11-25 | 421.659401 | 421.816900 | death_cross |
| yahoo | MSFT | 1d | 2024-12-13 | 423.993400 | 423.768750 | golden_cross |
| yahoo | MSFT | 1d | 2025-02-25 | 425.699199 | 426.214900 | death_cross |
| yahoo | MSFT | 1d | 2025-06-10 | 419.993601 | 418.662750 | golden_cross |
| yahoo | MSFT | 1d | 2026-01-21 | 482.722000 | 482.975600 | death_cross |
| yahoo | MSFT | 1d | 2026-08-31 | 433.210399 | 431.168699 | golden_cross |
| yahoo | NVDA | 1d | 2023-01-24 | 16.246100 | 16.243660 | golden_cross |
| yahoo | NVDA | 1d | 2025-03-20 | 127.386600 | 127.749615 | death_cross |
| yahoo | NVDA | 1d | 2025-06-27 | 129.561200 | 129.203550 | golden_cross |
| yahoo | NVDA | 1d | 2026-11-27 | 202.277402 | 202.676300 | death_cross |

The same events with the previous session's averages:

| symbol | bar_date | session_number | previous_sma_50 | previous_sma_200 | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- | --- |
| AAPL | 2023-03-23 | 307 | 147.776200 | 147.818650 | 148.340200 | 147.882600 | golden_cross |
| AAPL | 2024-03-13 | 551 | 184.199199 | 183.879550 | 183.771199 | 183.870250 | death_cross |
| AAPL | 2024-06-13 | 615 | 181.593600 | 182.112150 | 182.485400 | 182.282400 | golden_cross |
| AAPL | 2025-04-07 | 818 | 229.020400 | 229.006000 | 228.194000 | 228.841850 | death_cross |
| AAPL | 2025-09-15 | 928 | 221.125800 | 221.517700 | 221.588800 | 221.551850 | golden_cross |
| MSFT | 2023-03-21 | 305 | 252.303801 | 252.507450 | 253.280801 | 252.503450 | golden_cross |
| MSFT | 2024-11-01 | 713 | 420.791001 | 420.745800 | 420.687401 | 420.828300 | death_cross |
| MSFT | 2024-11-13 | 721 | 421.381201 | 421.398050 | 421.707201 | 421.481100 | golden_cross |
| MSFT | 2024-11-25 | 729 | 421.910400 | 421.825700 | 421.659401 | 421.816900 | death_cross |
| MSFT | 2024-12-13 | 742 | 423.378801 | 423.600600 | 423.993400 | 423.768750 | golden_cross |
| MSFT | 2025-02-25 | 789 | 426.607799 | 426.272100 | 425.699199 | 426.214900 | death_cross |
| MSFT | 2025-06-10 | 862 | 418.151201 | 418.428850 | 419.993601 | 418.662750 | golden_cross |
| MSFT | 2026-01-21 | 1016 | 483.781801 | 482.620600 | 482.722000 | 482.975600 | death_cross |
| MSFT | 2026-08-31 | 1169 | 430.652598 | 431.175649 | 433.210399 | 431.168699 | golden_cross |
| NVDA | 2023-01-24 | 266 | 16.136320 | 16.269370 | 16.246100 | 16.243660 | golden_cross |
| NVDA | 2025-03-20 | 806 | 128.004600 | 127.705130 | 127.386600 | 127.749615 | death_cross |
| NVDA | 2025-06-27 | 874 | 128.650200 | 128.947150 | 129.561200 | 129.203550 | golden_cross |
| NVDA | 2026-11-27 | 1231 | 203.654402 | 202.874100 | 202.277402 | 202.676300 | death_cross |

`golden_cross` in the live run: **yes**.

`death_cross` in the live run: **yes**.

Warm-up. AAPL sessions 199 to 201 (200 is the first full `sma_200`, 201 the first that can signal):

| symbol | bar_date | session_number | previous_sma_50 | previous_sma_200 | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- | --- |
| AAPL | 2022-10-17 | 199 | 156.350800 | NULL | 155.892000 | NULL | NULL |
| AAPL | 2022-10-18 | 200 | 155.892000 | NULL | 155.469600 | 157.829700 | NULL |
| AAPL | 2022-10-19 | 201 | 155.469600 | 157.829700 | 155.048400 | 157.638950 | NULL |

Events in sessions 1 to 200, all tickers: **0**

Sessions strictly on the same side as the session before: 3129. Events among them: **0**

## 5. Replay with the saved batch ID

Silver and Gold ran again. Bronze did not, so Yahoo was not called.

| notebook | returned |
| --- | --- |
| 02_silver | `{"batch_id": "83efbc29643541900cf04d10ed6294acc08044a6bf25d6f55db4e102dfc1492b", "accepted": 3747, "rejected_by_reason": {}, "warnings": {"zero_volume": 0}}` |
| 03_gold | `{"monthly_rows": 180, "sessions": 3747, "crossover_events": 18}` |

| table | rows before | rows after | every value identical |
| --- | --- | --- | --- |
| silver | 3747 | 3747 | yes |
| quarantine (this batch) | 0 | 0 | yes |
| gold_monthly | 180 | 180 | yes |
| gold_crossovers | 18 | 18 | yes |

Duplicate bar keys in Silver after replay: **0**

## 6. Inline check: Silver rules

| inline bar | date | volume | result |
| --- | --- | --- | --- |
| weekend, fractional volume | 2025-03-01 | 1200.500000 | weekend_session |
| weekend, whole volume | 2025-03-02 | 1200 | weekend_session |
| weekend, negative volume (baseline runs first) | 2025-03-08 | -1 | invalid_ohlcv |
| weekday, fractional volume | 2025-03-03 | 1200.500000 | fractional_volume |
| weekday, whole volume 1200.0 | 2025-03-04 | 1200 | accepted |
| weekday, zero volume | 2025-03-05 | 0 | accepted |
| same key as below, fractional volume | 2025-03-06 | 900.500000 | fractional_volume |
| same key as above, whole volume (no conflict) | 2025-03-06 | 900 | accepted |
| conflict, first version, zero volume | 2025-03-07 | 0 | conflicting_bar_key |
| conflict, second version | 2025-03-07 | 500 | conflicting_bar_key |

`zero_volume` warning count: **1**. The conflicting zero-volume bar is not counted.

Monthly rollup of the accepted inline bars:

| bars rolled up | observed_sessions | total_volume |
| --- | --- | --- |
| all accepted inline bars | 3 | 2100 |
| zero-volume bar alone | 1 | 0 |

## 7. Inline check: crossovers

Four made-up tickers. `GOLDEN` and `DEATH` close at 100 for 200 sessions, then at 110 or 90. `FLAT` closes at 100.1 throughout. `WARMUP` has only 200 sessions and jumps on the last.

| symbol | bar_date | session_number | previous_sma_50 | previous_sma_200 | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- | --- |
| DEATH | 2024-10-03 | 199 | 100 | NULL | 100 | NULL | NULL |
| DEATH | 2024-10-04 | 200 | 100 | NULL | 100 | 100 | NULL |
| DEATH | 2024-10-07 | 201 | 100 | 100 | 99.800000 | 99.950000 | death_cross |
| DEATH | 2024-10-08 | 202 | 99.800000 | 99.950000 | 99.600000 | 99.900000 | NULL |
| DEATH | 2024-10-09 | 203 | 99.600000 | 99.900000 | 99.400000 | 99.850000 | NULL |
| FLAT | 2024-10-03 | 199 | 100.100000 | NULL | 100.100000 | NULL | NULL |
| FLAT | 2024-10-04 | 200 | 100.100000 | NULL | 100.100000 | 100.100000 | NULL |
| FLAT | 2024-10-07 | 201 | 100.100000 | 100.100000 | 100.100000 | 100.100000 | NULL |
| FLAT | 2024-10-08 | 202 | 100.100000 | 100.100000 | 100.100000 | 100.100000 | NULL |
| FLAT | 2024-10-09 | 203 | 100.100000 | 100.100000 | 100.100000 | 100.100000 | NULL |
| FLAT | 2024-10-10 | 204 | 100.100000 | 100.100000 | 100.100000 | 100.100000 | NULL |
| FLAT | 2024-10-11 | 205 | 100.100000 | 100.100000 | 100.100000 | 100.100000 | NULL |
| GOLDEN | 2024-10-03 | 199 | 100 | NULL | 100 | NULL | NULL |
| GOLDEN | 2024-10-04 | 200 | 100 | NULL | 100 | 100 | NULL |
| GOLDEN | 2024-10-07 | 201 | 100 | 100 | 100.200000 | 100.050000 | golden_cross |
| GOLDEN | 2024-10-08 | 202 | 100.200000 | 100.050000 | 100.400000 | 100.100000 | NULL |
| GOLDEN | 2024-10-09 | 203 | 100.400000 | 100.100000 | 100.600000 | 100.150000 | NULL |
| WARMUP | 2024-10-03 | 199 | 100 | NULL | 100 | NULL | NULL |
| WARMUP | 2024-10-04 | 200 | 100 | NULL | 100.200000 | 100.050000 | NULL |

Only the first session after each move signals. Sessions 202 and 203 stay on the same side and do not repeat it. `FLAT` and `WARMUP` emit nothing.

To rerun sections 6 and 7 alone, in a notebook in this folder:

```python
import evidence_checks as e
print(e.inline_silver_check(spark))
print(e.inline_crossover_check(spark))
```
