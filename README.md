# Pipeline Run Evidence & Verification

## 1. Setup, Launch Instructions, and Run Parameters

### Setup & Launch Instructions
1. Ensure all pipeline files reside in the same Databricks Workspace / Git folder:
   - `00_run_pipeline.ipynb` — Single runnable pipeline driver notebook (`dbutils.notebook.run` orchestration)
   - `01_bronze.ipynb` — Bronze Yahoo Finance snapshot ingestion notebook (`yfinance==1.9.0` configured in Environment dependencies)
   - `02_silver.ipynb` — Silver validation, quarantine routing, `zero_volume` warning counter, and Delta `MERGE` notebook
   - `03_gold.ipynb` — Gold monthly OHLCV rollup and daily 50/200 SMA crossover signals notebook
   - `04_verify_and_checks.ipynb` — Rerunnable verification queries, replay comparison, and inline Spark checks (auto-detects latest `batch_id` from Bronze or accepts an explicit `batch_id` widget)
   - `fetch_yahoo.py` — Local helper module imported by `01_bronze.ipynb`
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
## 2. Medallion Lake Flow Diagram

This document illustrates how `00_run_pipeline.ipynb` orchestrates the Bronze → Silver → Gold Medallion pipeline for `stock_hw1` (`AAPL`, `MSFT`, `NVDA`, `2025-06-01` to `2026-12-29`), including replay mode and the isolated inline Spark checks used for unexercised edge cases.

![Medallion Lake Flow](lake-flow.png)
