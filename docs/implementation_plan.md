# Phase 1 Implementation Plan (Frozen Decisions — MariaDB Edition)

## 1. Frozen Engineering Decisions

1. **Database Engine:** MariaDB (`InnoDB`, `utf8mb4`, `DATETIME(6)` UTC, `STRICT_ALL_TABLES`) via `DATABASE_URL` (plus `docker-compose.yml` using `mariadb:11.4` for reproducible setups).
2. **Migration Framework:** Alembic + SQLAlchemy 2.0 + `pymysql` + `cryptography`.
3. **Temporal Interval Semantics:** Half-open `[valid_from, valid_to)` stored as UTC `DATETIME(6)` (`UtcDateTime`), enforced via `CHECK (valid_to IS NULL OR valid_to > valid_from)` and `BEFORE INSERT` / `BEFORE UPDATE` `SIGNAL SQLSTATE '45000'` overlap-prevention triggers. `valid_to IS NULL` denotes an open-ended interval.
4. **Time-Series Partitioning:** `ohlcv_daily` uses MariaDB `PARTITION BY RANGE (YEAR(trade_date))` across yearly partitions.
5. **Exchange Calendar Source (Pillar 2):** `exchange_calendars` (`XNYS`, `XNAS`, `XBOM` for `XBOM`/`XNSE`) materialized into `exchange_sessions`, layered with `calendar_overrides` for special sessions (e.g., Muhurat trading, unscheduled closures).
6. **Dual-Market Data Providers (Pillar 4):**
   - **US:** SEC EDGAR (`data.sec.gov` submissions) with strict rate limiting and configurable `SEC_USER_AGENT`; Yahoo Finance (`yfinance`) for OHLCV & corporate actions via pluggable provider interface.
   - **India:** Official NSE/BSE archive/API endpoints where accessible + Yahoo Finance (`.NS`/`.BO`) OHLCV fallback, recording exact source provenance and failing transparently (`BLOCKED`) on anti-bot/WAF gates.
7. **Event-Return Methodology (Pillar 5):** Market Model (OLS alpha/beta over `[-250, -21]`), Market-Adjusted, and Mean-Adjusted returns; `t=0` aligned to `next_exec_session_open_utc` (open-to-close on `t=0`, close-to-close thereafter); CAR & BHAR with cross-sectional, Patell, and BMP t-statistics.
8. **Interactive Visualization (Deliverable 15):** FastAPI backend serving a self-contained dark-theme (`#0B0F17` / `#111827`, `#06B6D4` cyan, `#14B8A6` teal, `#EAB308` yellow) interactive analytical web UI with Plotly charts.
