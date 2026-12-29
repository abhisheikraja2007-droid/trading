# System Architecture

## Overview

The platform enforces Point-in-Time (PiT) financial data integrity across five layered modules:

1. **Temporal Schema (`src/pit_research/db` & `migrations/`):**
   - MariaDB InnoDB schema (`utf8mb4`) with session-enforced UTC (`SET time_zone = '+00:00'`) and `STRICT_ALL_TABLES` SQL mode.
   - `UtcDateTime` stores microsecond-precision `DATETIME(6)` in UTC (avoiding Y2038 `TIMESTAMP` bounds).
   - Immutable `entities` registry with `CHAR(36)` UUID primary keys.
   - Temporal validity tables (`entity_metadata_history`, `security_identifiers`, `universe_membership`) enforce half-open `[valid_from, valid_to)` intervals via `CHECK (valid_to IS NULL OR valid_to > valid_from)` and MariaDB `BEFORE INSERT` / `BEFORE UPDATE` `SIGNAL SQLSTATE '45000'` triggers preventing overlapping intervals.
   - `ohlcv_daily` uses MariaDB `PARTITION BY RANGE (YEAR(trade_date))` for yearly time-series pruning, keyed by `(entity_id, exchange, trade_date, adjustment_methodology)`.
2. **Exchange Calendars & Execution Mapping (`src/pit_research/calendars`):**
   - Materializes `XNYS`, `XNAS` (`America/New_York`) and `XNSE`, `XBOM` (`Asia/Kolkata`) sessions from `exchange_calendars` layered with `calendar_overrides`.
   - `map_to_next_exec_session` maps any UTC publication timestamp strictly forward (`session_open_utc > published_at_utc`) to `next_exec_session_open_utc`.
3. **Survivorship-Bias-Free Universe (`src/pit_research/universe`):**
   - Deterministic UUID5 seeder covering US and Indian equities including delisted (`TWTR`, `SIVB`), merged (`HDFC`, `MINDTREE`), and renamed (`FB` -> `META`) securities.
4. **Dual-Market Ingestion & Quality (`src/pit_research/ingestion`):**
   - `SecEdgarWorker` (`data.sec.gov`), `IndiaMarketWorker` (`api.bseindia.com` / `nseindia.com` + `yfinance`), and `YahooFinancePriceProvider`.
   - `DataQualityVerifier` audits look-ahead constraints, missing trading-day bars, OHLC invariants, and partitioned `ohlcv_daily` entity integrity into `data_quality_audit`.
5. **Event Study Engine & Visualization (`src/pit_research/event_study`, `src/pit_research/api`):**
   - Computes Market Model (OLS), Market-Adjusted, and Mean-Adjusted AR, CAR, and BHAR with `t=0` aligned to `next_exec_session_open_utc` (open-to-close on `t=0`, close-to-close otherwise), plus cross-sectional `t`, Patell `z`, and BMP `t` statistics.
   - FastAPI backend serving a dark-theme interactive Plotly dashboard (`/`).
