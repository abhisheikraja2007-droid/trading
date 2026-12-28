# System Architecture

## Overview

The platform enforces Point-in-Time (PiT) financial data integrity across five layered modules:

1. **Temporal Schema (`src/pit_research/db` & `migrations/`):**
   - Immutable `entities` registry with `entity_id` UUID primary keys.
   - Bitemporal/validity tables (`entity_metadata_history`, `security_identifiers`, `universe_membership`) using half-open UTC intervals `[valid_from, valid_to)`, generated `tstzrange` columns, and PostgreSQL GiST `EXCLUDE` constraints to prevent overlapping intervals at the database level.
   - `ohlcv_daily` partitioned as a TimescaleDB hypertable on `trade_ts_utc`, keyed by `(entity_id, exchange, trade_ts_utc, adjustment_methodology)`.
2. **Exchange Calendars & Execution Mapping (`src/pit_research/calendars`):**
   - Materializes `XNYS`, `XNAS` (`America/New_York`) and `XNSE`, `XBOM` (`Asia/Kolkata`) sessions from `exchange_calendars` layered with `calendar_overrides`.
   - `map_to_next_exec_session` maps any UTC publication timestamp strictly forward (`session_open_utc > published_at_utc`) to `next_exec_session_open_utc`.
3. **Survivorship-Bias-Free Universe (`src/pit_research/universe`):**
   - Deterministic UUID5 seeder covering US and Indian equities including delisted (`TWTR`, `SIVB`), merged (`HDFC`, `MINDTREE`), and renamed (`FB` -> `META`) securities.
4. **Dual-Market Ingestion & Quality (`src/pit_research/ingestion`):**
   - `SecEdgarWorker` (`data.sec.gov`), `IndiaMarketWorker` (`api.bseindia.com` / `nseindia.com` + `yfinance`), and `YahooFinancePriceProvider`.
   - `DataQualityVerifier` audits look-ahead constraints, missing trading-day bars, and OHLC invariants into `data_quality_audit`.
5. **Event Study Engine & Visualization (`src/pit_research/event_study`, `src/pit_research/api`):**
   - Computes Market Model (OLS), Market-Adjusted, and Mean-Adjusted AR, CAR, and BHAR with `t=0` aligned to `next_exec_session_open_utc` (open-to-close on `t=0`, close-to-close otherwise), plus cross-sectional `t`, Patell `z`, and BMP `t` statistics.
   - FastAPI backend serving a dark-theme interactive Plotly dashboard (`/`).
