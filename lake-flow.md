# Lake flow

```mermaid
flowchart TD
  yahoo["Yahoo Finance<br/>daily bars: AAPL, MSFT, NVDA"]
  bronze[("prefix_bronze<br/>one raw snapshot per ticker")]
  yahoo -->|"01_bronze fetches"| bronze
  bronze -->|"rows for this batch_id"| dedupe
  bronze -.->|"batch_id handoff through run_pipeline"| dedupe

  subgraph silver_stage["02_silver"]
    dedupe["Collapse exact duplicates"]
    check1{"Check 1<br/>baseline row checks"}
    check2{"Check 2<br/>weekend bar?"}
    check3{"Check 3<br/>fractional volume?"}
    conflict{"Conflicting values<br/>for one bar key?"}
    warn["Count accepted bars with volume = 0"]
    dedupe --> check1
    check1 -->|"valid"| check2
    check2 -->|"weekday"| check3
    check3 -->|"whole or zero"| conflict
    conflict -->|"no conflict: accepted"| warn
  end

  report["zero_volume warning count<br/>Silver output and evidence.md"]
  silver[("prefix_silver<br/>accepted bars, one per key")]
  quarantine[("prefix_quarantine<br/>bar + reject_reason + batch_id")]
  warn -.->|"count only"| report
  warn -->|"every accepted bar, warned or not"| silver

  check1 -->|"missing_or_unparseable_record<br/>invalid_session_date<br/>invalid_ohlcv"| quarantine
  check2 -->|"weekend_session"| quarantine
  check3 -->|"fractional_volume"| quarantine
  conflict -->|"conflicting_bar_key"| quarantine

  subgraph gold_stage["03_gold"]
    rollup["Monthly rollup"]
    sma["Daily sma_50 and sma_200<br/>compared with previous session"]
  end
  silver --> rollup
  silver --> sma
  monthly[("prefix_gold_monthly")]
  crossovers[("prefix_gold_crossovers")]
  rollup --> monthly
  sma -->|"golden_cross, death_cross"| crossovers

  classDef store fill:#e8f0fe,stroke:#3367d6,color:#111
  classDef reject fill:#fde8e8,stroke:#c0392b,color:#111
  classDef warned fill:#fff4d6,stroke:#b7791f,color:#111
  class bronze,silver,monthly,crossovers store
  class quarantine reject
  class warn,report warned
```

`prefix` is the `prefix` setting. Quarantine feeds neither Gold table.

## Two bars traced through the diagram

Both are **inline check examples**, not live Yahoo rows. They run through the same rule code in
`stock_rules.py` but are never written to the published tables. The path shown is where a live bar like
them would go. Results are in section 6 of `evidence.md`.

| Step | Rejected weekend bar | Accepted zero-volume bar |
| --- | --- | --- |
| Example | AAPL, Saturday 1 March 2025, volume 1200.5 | AAPL, Wednesday 5 March 2025, volume 0 |
| Check 1, baseline | passes | passes, because volume 0 is allowed |
| Check 2, weekend | **rejected** as `weekend_session` | passes |
| Check 3, fractional volume | not reached, so it gets no second reason | passes, because 0 is a whole number |
| Conflict check | not reached | passes |
| Warning | none | adds 1 to the `zero_volume` count |
| Destination | `prefix_quarantine`, with its reason and `batch_id` | `prefix_silver` |
| Gold | never reaches it | adds 1 session and 0 volume to March 2025, and its close counts in the averages |
