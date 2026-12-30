# Pipeline Run Evidence & Verification

## 1. Setup, Launch Instructions, and Run Parameters

### Setup & Launch Instructions
1. Ensure all pipeline files reside in the same Databricks Workspace / Git folder:
   - `00_run_pipeline.ipynb` — Single runnable pipeline driver notebook (`dbutils.notebook.run` orchestration)
   - `01_bronze.ipynb` — Bronze Yahoo Finance snapshot ingestion notebook (`yfinance==1.9.0` configured in Environment dependencies)
   - `02_silver.ipynb` — Silver validation, quarantine routing, `zero_volume` warning counter, and Delta `MERGE` notebook
   - `03_gold.ipynb` — Gold monthly OHLCV rollup and daily 50/200 SMA crossover signals notebook
   - `04_verify_and_checks.ipynb` — Rerunnable verification queries, replay comparison, and inline Spark checks (auto-detects latest `batch_id` from Bronze or accepts an explicit `batch_id` widget)
   - `fetch_yahoo.ipynb` — Local helper module imported by `01_bronze.ipynb`
2. Attach **Serverless** compute to `00_run_pipeline.ipynb` and click **Run all**:
   - Leave `replay_batch_id` empty (`""`) for a full live run (`01_bronze.ipynb` → `02_silver.ipynb` → `03_gold.ipynb`).
   - Provide an existing `batch_id` in `replay_batch_id` to replay `02_silver.ipynb` and `03_gold.ipynb` directly from `stock_hw1_bronze` without refetching from Yahoo Finance.
3. Failure propagation: `00_run_pipeline.ipynb` runs stages sequentially via `dbutils.notebook.run(...)`. Any uncaught exception in an upstream notebook fails the driver immediately so downstream stages do not execute.
### Known Limitations & Replay Notes
- **Replay mode ignores fetch widgets:** When `replay_batch_id` is set in `00_run_pipeline.ipynb`, `01_bronze.ipynb` is skipped, so `symbols`, `start`, and `end` are not used for fetching—passing hardcoded values in `04_verify_and_checks.ipynb` is mainly a readability/consistency caveat rather than a functional bug.
- **Re-running against a different batch range:** If a grader replays a `batch_id` captured from another date window (for example, `2024-01-01` to `2024-12-31`), the hardcoded `start`/`end` arguments in `04_verify_and_checks.ipynb` will not match that batch's metadata unless updated to read from widgets or the Bronze snapshot row.
### Recorded Live Run Settings
| Parameter | Value |
| :--- | :--- |
| **Entry Point** | `00_run_pipeline.ipynb` |
| **Catalog** | `workspace` |
| **Schema** | `default` |
| **Prefix** | `stock_hw1` |
| **Symbols** | `AAPL,MSFT,NVDA` |
| **Start Date (inclusive)** | `2025-06-01` |
| **End Date (exclusive)** | `2026-12-29` |
| **Bronze `batch_id`** | `34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127` |
| **`inject_bad_bar`** | `no` |
| **`run_storage_lab`** | `no` |
| **`replay_batch_id` (Live Run)** | `""` (empty — live Yahoo Finance download) |

### End-to-End Driver Run Output
![Pipeline Run Execution](pipeline_run.png)

```text
Running Stage 1: 01_bronze...
Stage 1 complete. Bronze batch_id: 34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127
Running Stage 2: 02_silver for batch_id=34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127...
Stage 2 complete: accepted=1188, rejected=0, zero_volume_warnings=0
Running Stage 3: 03_gold...
Stage 3 complete: monthly_rows=57, crossover_events=2
Pipeline finished successfully for prefix='stock_hw1', batch_id='34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127'.
```

---

## 2. Bronze Snapshot & Automatic Batch Handoff Verification

Querying `workspace.default.stock_hw1_bronze` confirms 3 raw JSON snapshot rows (1 per ticker) stored under `batch_id = 34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127`. `01_bronze.ipynb` returned this `batch_id` via `dbutils.notebook.exit(batch_id)` and `00_run_pipeline.ipynb` passed it directly to `02_silver.ipynb`:

| `batch_id` | `source` | `symbol` | `bar_interval` | `requested_from` | `requested_to_exclusive` | `fetched_at` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127` | `yahoo` | `AAPL` | `1d` | `2025-06-01` | `2026-12-29` | `2026-12-30T06:16:...` |
| `34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127` | `yahoo` | `MSFT` | `1d` | `2025-06-01` | `2026-12-29` | `2026-12-30T06:16:...` |
| `34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127` | `yahoo` | `NVDA` | `1d` | `2025-06-01` | `2026-12-29` | `2026-12-30T06:16:...` |

---

## 3. Published Silver Counts and Sample Bars

### Accepted Daily Bar Count per Ticker (`workspace.default.stock_hw1_silver`)
Total accepted rows in `stock_hw1_silver`: **1,188 daily bars** (**396** accepted daily bars per ticker, satisfying the 201+ accepted daily bars per ticker requirement):

| `symbol` | `accepted_bars` | `first_bar` | `last_bar` |
| :--- | ---: | :--- | :--- |
| `AAPL` | `396` | `2025-06-02` | `2026-12-28` |
| `MSFT` | `396` | `2025-06-02` | `2026-12-28` |
| `NVDA` | `396` | `2025-06-02` | `2026-12-28` |

### Sample Dates and Volumes (`stock_hw1_silver`)
| `source` | `symbol` | `bar_interval` | `bar_date` | `open` | `high` | `low` | `close` | `volume` |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `yahoo` | `AAPL` | `1d` | `2025-06-02` | `200.2800` | `202.1300` | `200.1200` | `201.7000` | `35423300` |
| `yahoo` | `AAPL` | `1d` | `2025-06-03` | `201.3500` | `203.7700` | `200.9600` | `203.2700` | `46381600` |
| `yahoo` | `AAPL` | `1d` | `2025-06-04` | `202.9100` | `206.2400` | `202.1000` | `202.8200` | `43604000` |
| `yahoo` | `AAPL` | `1d` | `2025-06-05` | `203.5000` | `204.7500` | `200.1500` | `200.6300` | `55126100` |
| `yahoo` | `AAPL` | `1d` | `2025-06-06` | `203.0000` | `205.7000` | `202.0500` | `203.9200` | `46607700` |

---

## 4. Quarantine Counts by Reason and Zero-Volume Warning Count

- **Quarantine table (`workspace.default.stock_hw1_quarantine`) for batch `34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127`:** **0 rejected rows** (`No rows returned` across all rejection reasons).
- **Zero-volume warning count reported by `02_silver.ipynb`:** **`zero_volume_warnings = 0`** (reported explicitly even when zero).

---

## 5. Monthly Gold vs. Silver Reconciliation (`AAPL`, June 2025)

`workspace.default.stock_hw1_gold_monthly` contains **57 rows** (3 tickers × 19 calendar months from `2025-06-01` through `2026-12-01`). Reconciling `AAPL` for `bar_month = 2025-06-01` against a direct aggregation over `workspace.default.stock_hw1_silver`:

| Layer / Source Query | `symbol` | `bar_month` | `observed_sessions` | `total_volume` |
| :--- | :--- | :--- | ---: | ---: |
| `gold_monthly` (`stock_hw1_gold_monthly`) | `AAPL` | `2025-06-01` | `20` | `1100409300` |
| `silver_agg` (`COUNT(*)` & `SUM(volume)` on `stock_hw1_silver`) | `AAPL` | `2025-06-01` | `20` | `1100409300` |

Both `observed_sessions` (`20`) and `total_volume` (`1,100,409,300`) match identically.

---

## 6. Published Gold Crossovers & Edge-Case Verification

### Published Crossover Table (`workspace.default.stock_hw1_gold_crossovers`)
`stock_hw1_gold_crossovers` published **2 live crossover signal rows** — covering both `golden_cross` and `death_cross` from live Silver data:

| `source` | `symbol` | `bar_interval` | `bar_date` | `sma_50` | `sma_200` | `signal_type` |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- |
| `yahoo` | `MSFT` | `1d` | `2026-08-31` | `433.2103985595703` | `431.1686993408203` | `golden_cross` |
| `yahoo` | `NVDA` | `1d` | `2026-11-27` | `202.27740173339844` | `202.67630027770996` | `death_cross` |

### Previous and Current Session SMA Proof for Live Signals
| `symbol` | `rn` | `prev_date` | `prev_sma_50` | `prev_sma_200` | `bar_date` | `sma_50` | `sma_200` | `signal_type` |
| :--- | ---: | :--- | ---: | ---: | :--- | ---: | ---: | :--- |
| `MSFT` | `314` | `2026-08-28` | `430.6526` | `431.1756` | `2026-08-31` | `433.2104` | `431.1687` | `golden_cross` |
| `NVDA` | `376` | `2026-11-25` | `203.6544` | `202.8741` | `2026-11-27` | `202.2774` | `202.6763` | `death_cross` |

- **`golden_cross` (`MSFT`, bar `314`, `2026-08-31`):** On the immediately preceding observed session (`2026-08-28`), `prev_sma_50` (`430.6526`) `<=` `prev_sma_200` (`431.1756`). On `2026-08-31`, `sma_50` (`433.2104`) `>` `sma_200` (`431.1687`).
- **`death_cross` (`NVDA`, bar `376`, `2026-11-27`):** On the immediately preceding observed session (`2026-11-25`), `prev_sma_50` (`203.6544`) `>=` `prev_sma_200` (`202.8741`). On `2026-11-27`, `sma_50` (`202.2774`) `<` `sma_200` (`202.6763`).

### Non-Event Verification (Warm-Up Rows, Consecutive Same-Side Sessions, and Equality)
1. **Warm-up boundary (`MSFT` bars `199..202`):** Partial averages are suppressed during warm-up (`rn < 200` has `sma_200 = NULL`), and `rn = 200` has no prior 200-session SMA (`prev_sma_200 = NULL`), so no signal can fire before bar `201`:

   | `symbol` | `rn` | `bar_date` | `sma_50` | `sma_200` | `signal_type` |
   | :--- | ---: | :--- | ---: | ---: | :--- |
   | `MSFT` | `199` | `2026-03-17` | `426.2154` | `NULL` | `NULL` |
   | `MSFT` | `200` | `2026-03-18` | `424.5942` | `482.3338` | `NULL` |
   | `MSFT` | `201` | `2026-03-19` | `422.8044` | `481.9691` | `NULL` |
   | `MSFT` | `202` | `2026-03-20` | `420.7724` | `481.5636` | `NULL` |

2. **Consecutive sessions strictly on the same side (`AAPL` bars `201..205`):** Across all post-warmup sessions for `AAPL`, `sma_50` remained strictly above `sma_200`, emitting **0 crossover events**:

   | `symbol` | `rn` | `bar_date` | `prev_sma_50` | `prev_sma_200` | `sma_50` | `sma_200` | `signal_type` |
   | :--- | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
   | `AAPL` | `201` | `2026-03-19` | `261.6448` | `246.3631` | `261.3768` | `246.5994` | `NULL` |
   | `AAPL` | `202` | `2026-03-20` | `261.3768` | `246.5994` | `261.1300` | `246.8230` | `NULL` |
   | `AAPL` | `203` | `2026-03-23` | `261.1300` | `246.8230` | `260.9790` | `247.0664` | `NULL` |
   | `AAPL` | `204` | `2026-03-24` | `260.9790` | `247.0664` | `260.8244` | `247.3214` | `NULL` |
   | `AAPL` | `205` | `2026-03-25` | `260.8244` | `247.3214` | `260.6718` | `247.5649` | `NULL` |

3. **Equality on current session (`sma_50 == sma_200`):** Verified via an isolated inline Spark sequence of 202 constant-close bars (`close = 100.0` for symbol `TEST`), confirming that `sma_50 == sma_200` on bars `201` and `202` emits **no signal** (`signal_type = NULL`):

   | `symbol` | `rn` | `bar_date` | `prev_sma_50` | `prev_sma_200` | `sma_50` | `sma_200` | `signal_type` |
   | :--- | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
   | `TEST` | `200` | `2025-07-19` | `100.0` | `NULL` | `100.0` | `100.0` | `NULL` |
   | `TEST` | `201` | `2025-07-20` | `100.0` | `100.0` | `100.0` | `100.0` | `NULL` |
   | `TEST` | `202` | `2025-07-21` | `100.0` | `100.0` | `100.0` | `100.0` | `NULL` |

---

## 7. Replay Verification (Same `batch_id` Without Refetching Yahoo Finance)

Invoking `00_run_pipeline.ipynb` with `replay_batch_id = "34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127"` bypassed `01_bronze.ipynb` (no external Yahoo Finance request), re-executed `02_silver.ipynb` (`MERGE INTO` Silver + `REPLACE WHERE batch_id = ...` Quarantine), and rebuilt both Gold tables via `03_gold.ipynb`:

```text
Before counts: {'bronze_batch_rows': 3, 'silver_rows': 1188, 'quarantine_batch_rows': 0, 'gold_monthly_rows': 57, 'gold_crossover_rows': 2}
After counts:  {'bronze_batch_rows': 3, 'silver_rows': 1188, 'quarantine_batch_rows': 0, 'gold_monthly_rows': 57, 'gold_crossover_rows': 2}
Before monthly totals: {'sessions': 1188, 'vol': 100700431600}
After monthly totals:  {'sessions': 1188, 'vol': 100700431600}
Crossovers identical before vs after: True
Duplicate Silver bar keys after replay: 0
```

| Check / Metric | Before Replay | After Replay | Result |
| :--- | ---: | ---: | :--- |
| `stock_hw1_bronze` rows for `batch_id` | `3` | `3` | Identical |
| `stock_hw1_silver` accepted rows | `1,188` | `1,188` | Identical |
| `stock_hw1_quarantine` rows for `batch_id` | `0` | `0` | Identical |
| `stock_hw1_gold_monthly` row count | `57` | `57` | Identical |
| `stock_hw1_gold_monthly` `SUM(observed_sessions)` | `1,188` | `1,188` | Identical |
| `stock_hw1_gold_monthly` `SUM(total_volume)` | `100,700,431,600` | `100,700,431,600` | Identical |
| `stock_hw1_gold_crossovers` rows & values | `2` (`MSFT 2026-08-31`, `NVDA 2026-11-27`) | `2` (`MSFT 2026-08-31`, `NVDA 2026-11-27`) | Identical (`True`) |
| Duplicate `(source, symbol, bar_interval, bar_date)` keys in Silver | `0` | `0` | `0` duplicates |

---

## 8. Inline Spark Checks for Unexercised Silver Rules (Isolated from Live Tables)

Because live daily Yahoo Finance data for `AAPL`, `MSFT`, and `NVDA` had no weekend bars, fractional volumes, or zero-volume bars, the inline Spark suite constructs 4 synthetic bars in memory and runs the exact Silver validation order (baseline checks → `weekend_session` → `fractional_volume` → key conflict check → `zero_volume` warning counter) and Gold monthly rollup without writing to published tables:

### Rejected Inline Bars (Proving Rule Precedence)
| `symbol` | `bar_date` | Day of Week | `volume` | `final_reject_reason` | Verification |
| :--- | :--- | :--- | ---: | :--- | :--- |
| `AAPL` | `2026-06-06` | Saturday | `1500.75` | `weekend_session` | Weekend + fractional volume receives **only** `weekend_session` |
| `AAPL` | `2026-06-08` | Monday | `1500.25` | `fractional_volume` | Weekday fractional volume is rejected (never rounded) |

### Accepted Inline Bars & Zero-Volume Warning Count
- **`inline zero_volume warning count: 1`**

| `symbol` | `bar_date` | Day of Week | `close` | `volume` | Verification |
| :--- | :--- | :--- | ---: | ---: | :--- |
| `AAPL` | `2026-06-09` | Tuesday | `207.0` | `0.0` | Accepted into Silver; triggers `1` `zero_volume` warning |
| `AAPL` | `2026-06-10` | Wednesday | `209.0` | `1200.0` | Whole-valued double passes without warning |

### Inline Monthly Rollup Result
| `source` | `symbol` | `bar_interval` | `bar_month` | `observed_sessions` | `total_volume` |
| :--- | :--- | :--- | :--- | ---: | ---: |
| `yahoo` | `AAPL` | `1d` | `2026-06-01` | `2` | `1200.0` |

The accepted zero-volume bar (`2026-06-09`) contributed **`+1` observed session** (`1 + 1 = 2`) and **`+0.0` volume** (`0.0 + 1200.0 = 1200.0`) to the monthly rollup.