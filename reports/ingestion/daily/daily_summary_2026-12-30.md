# Daily PiT Ingestion Summary (2026-12-30)

- **Run ID:** `d4c1943a-c420-4951-b4e0-023f1862e30a`
- **Status:** `PARTIAL`
- **Universe:** `SANDBOX_48_V1`
- **Checkpoint Window:** `2026-12-26` -> `2026-12-30` (overlap `3` days)
- **Duration (s):** `118.58`

## Record Accounting

- **Records Retrieved:** `48`
- **Records Inserted:** `0`
- **Records Updated:** `40`
- **Duplicates Ignored:** `8`
- **Records Rejected:** `0`
- **OHLCV Bars Retrieved / Persisted:** `149` / `149`
- **Corporate Actions Persisted:** `0`
- **PiT Integrity Checks:** `4` passed, `2` failed, `0` blocked
- **Failed Providers:** `['yfinance']`

## Alerts

- **[ERROR] `PROVIDER_UNAVAILABLE`** (yfinance): Provider 'yfinance' reported BLOCKED/FAILED responses during daily ingestion.

## Data-Quality Warnings

- yfinance [DHFL.BO]: No OHLCV data returned by yfinance for DHFL.BO (XBOM) [2026-12-26, 2026-12-30]; symbol may be delisted or historical coverage unavailable.
- yfinance [HDFC.BO]: No OHLCV data returned by yfinance for HDFC.BO (XBOM) [2026-12-26, 2026-12-30]; symbol may be delisted or historical coverage unavailable.
- DQ FAIL [PRICES/db_missing_ohlcv_audit]: {'missing_bars_count': 882}
- DQ FAIL [FILINGS/db_ingestion_checkpoint_health]: {'total_checkpoints': 169, 'ok': 135, 'partial': 31, 'blocked': 0, 'failed': 3}
