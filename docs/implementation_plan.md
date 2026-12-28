# Phase 1 Implementation Plan (Frozen Decisions)

## 1. Frozen Engineering Decisions

1. **PostgreSQL + TimescaleDB Deployment:** Target a remote/managed PostgreSQL + TimescaleDB instance via `DATABASE_URL` (plus `docker-compose.yml` using `timescale/timescaledb:latest-pg16` for reproducible local/CI setups).
2. **Migration Framework:** Alembic + SQLAlchemy 2.0 + `psycopg` (v3).
3. **Temporal Interval Semantics:** Half-open `[valid_from, valid_to)` stored as UTC `TIMESTAMPTZ` columns plus a generated `tstzrange(valid_from, valid_to, '[)')` column with `EXCLUDE USING gist` preventing overlapping validity intervals per natural key. `valid_to IS NULL` denotes an open-ended interval.
4. **Exchange Calendar Source (Pillar 2):** `exchange_calendars` (`XNYS`, `XNAS`, `XNSE`, `XBOM`) materialized into `exchange_sessions`, layered with an explicit `calendar_overrides` table for special sessions (e.g., Muhurat trading, unscheduled closures).
5. **Dual-Market Data Providers (Pillar 4):**
   - **US:** SEC EDGAR (`data.sec.gov` submissions & XBRL companyfacts) with strict rate limiting and configurable `SEC_USER_AGENT`; Yahoo Finance (`yfinance`) for OHLCV & corporate actions via pluggable provider interface, explicitly auditing delisted coverage gaps.
   - **India:** Official NSE/BSE archive/API endpoints where accessible + Yahoo Finance (`.NS`/`.BO`) OHLCV fallback, recording exact source provenance and failing transparently on blocked/missing feeds.
6. **Event-Return Methodology (Pillar 5):** Support Market Model (OLS alpha/beta over configurable estimation window, default `[-250, -21]`), Market-Adjusted Return, and Mean-Adjusted Return. Align `t=0` to `next_exec_session_open_utc` (open-to-close return on `t=0`, close-to-close thereafter). Compute CAR and BHAR with cross-sectional, Patell, and Boehmer-Musumeci-Poulsen (BMP) t-statistics.
7. **Interactive Visualization (Deliverable 15):** FastAPI backend serving a self-contained dark-theme (`#0B0F17` / `#111827`, `#06B6D4` cyan, `#14B8A6` teal, `#EAB308` yellow) interactive analytical web UI with Plotly charts.

## 2. Pillar Dependency Graph

1. **Pillar 1 — Temporal Schema & Migrations:** Extensions (`timescaledb`, `btree_gist`), `entities`, `entity_metadata_history`, `security_identifiers`, `corporate_actions`, `exchange_sessions`, `calendar_overrides`, `ohlcv_daily` (hypertable), `universe_membership`, `filings`, `data_quality_audit`, `event_study_runs`, `event_study_observations`.
2. **Pillar 2 — Exchange Calendars & Execution Mapper:** Session sync from `exchange_calendars`, override merge, deterministic `map_to_next_exec_session(exchange, timestamp_utc)`.
3. **Pillar 3 — Survivorship-Bias-Free Universe Seeder:** Reproducible US + India entities including active, acquired/delisted, and ticker-changed cases with non-overlapping `[valid_from, valid_to)` metadata & ticker history.
4. **Pillar 4 — Dual-Market Ingestion & Quality Verification:** SEC EDGAR worker, Indian market worker, OHLCV & corporate-action persistence, immutable raw payload archive, automated data-quality audit checks.
5. **Pillar 5 — Event Study Calculator, Storage & Interactive UI:** Analytical calculator, DB persistence, FastAPI endpoints, interactive dark-theme dashboard, verification & documentation.

## 3. Acceptance & Test Strategy

- **Unit Tests:** Temporal interval math, DST/timezone transitions (`America/New_York`, `Asia/Kolkata`), calendar session & post-close/holiday/weekend execution mapping, Market Model OLS/CAR/BHAR/Patell/BMP analytical verification against exact fixtures, DQ validators, HTTP client parsing with recorded fixtures.
- **Integration Tests:** Alembic upgrade/downgrade round-trips, GiST exclusion constraint rejection on overlapping `[valid_from, valid_to)`, idempotent upserts, TimescaleDB hypertable chunking & as-of point-in-time queries, FastAPI endpoint round-trips.
- **Quality Gates:** `uv run ruff check`, `uv run mypy`, `uv run pytest`.
