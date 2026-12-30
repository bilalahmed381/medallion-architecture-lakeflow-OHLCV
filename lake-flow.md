# Medallion Lake Flow

This document illustrates how `00_run_pipeline.ipynb` orchestrates the Bronze → Silver → Gold Medallion pipeline for `stock_hw1` (`AAPL`, `MSFT`, `NVDA`, `2025-06-01` to `2026-12-29`), including replay mode and the isolated inline Spark checks used for unexercised edge cases.

![Medallion Lake Flow](lake-flow.png)

## Key Flow Notes

- **Batch handoff and replay:** In a live run, `01_bronze.ipynb` exits with `batch_id` (`34969aadbb6bf1e4211ce09c7777136b69699ad8e44b922cd8618caa4cd75127`), which `00_run_pipeline.ipynb` forwards to `02_silver.ipynb`. When `replay_batch_id` is set, `01_bronze.ipynb` is skipped and `02_silver.ipynb` / `03_gold.ipynb` re-read the existing Bronze snapshot.
- **Validation precedence:** Rejected bars route to `stock_hw1_quarantine` via `REPLACE WHERE batch_id = :batch` in order: baseline checks → `weekend_session` → `fractional_volume` → `conflicting_bar_key`. Zero-volume valid bars still pass into `stock_hw1_silver` while incrementing `zero_volume_warnings`.
- **Gold derivations and isolation:** `stock_hw1_gold_monthly` reconciles directly to `stock_hw1_silver` session counts (`1,188`), and `stock_hw1_gold_crossovers` enforces warm-up (`rn >= 200`, `LAG` present) and strict 50/200 SMA inequality. Inline Spark checks run on separate in-memory DataFrames and never write to the `stock_hw1_*` Delta tables.