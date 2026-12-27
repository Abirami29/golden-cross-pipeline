# Golden cross stock pipeline

Bronze downloads daily bars for AAPL, MSFT and NVDA. Silver validates them. Gold publishes a monthly
summary and the golden cross and death cross events. `run_pipeline` runs all three.

| File | Import as | Purpose |
| --- | --- | --- |
| `run_pipeline.py` | notebook | **Entry point.** Runs the stages in order, passes on `batch_id`, then replays and writes `evidence.md` |
| `01_bronze.py`, `02_silver.py`, `03_gold.py` | notebook | The three stages |
| `fetch_yahoo.py` | Python file | Yahoo download, unchanged from the lab |
| `stock_rules.py` | Python file | Silver rules and Gold calculations |
| `evidence_checks.py` | Python file | Table checks, replay comparison and inline checks |
| `lake-flow.md` | file | Diagram |

## Setup and launch

1. In Databricks, create a workspace folder and import all the files above into it. Databricks recognises
   the notebooks by their first line. The three Python files must stay files, in the same folder.
2. Open `run_pipeline` and attach **Serverless**. Bronze installs `yfinance==1.9.0` itself.
3. Run the first code cell to show the settings. Set `catalog` and `schema` to a place where you can
   create tables, and use a `prefix` you have not used before.
4. Click **Run all**.

The default dates, 2022-01-01 to 2026-12-24 (exclusive), cover well over the 201 sessions per ticker that
a signal needs. If a stage fails, `run_pipeline` stops there. Open the failed notebook run from the link
under the cell to see why.

To run the pipeline without the replay and checks, set `collect_evidence` to `no`.

## Changes from the lab

- Bronze returns its `batch_id`; Silver receives it as a parameter.
- Silver adds `weekend_session`, `fractional_volume` and the `zero_volume` warning count. Its rules moved
  to `stock_rules.py` so that the inline checks test the same code.
- `inject_bad_bar` now defaults to `no`.
- Gold adds `<prefix>_gold_crossovers`. The monthly SQL is unchanged.
