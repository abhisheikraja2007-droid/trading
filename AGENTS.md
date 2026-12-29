---
description: Project-wide database, real-data provenance, and test-isolation guardrails for the PiT financial research platform.
---

# PiT Financial Research Platform Guardrails

- **Database Engine Lock (MariaDB):** Always implement and maintain all database schemas, migrations, triggers, upserts, and queries for **MariaDB** (`mysql+pymysql://`, UTC `DATETIME(6)`, `CHECK` + `SIGNAL SQLSTATE '45000'` overlap triggers, yearly `PARTITION BY RANGE` on `eod_prices`), even if future prompts or specifications reference PostgreSQL or TimescaleDB by name.
- **Real Internet Data Only (Zero Hardcoded Samples):**
  - Never hardcode sample companies, fake tickers, synthetic OHLCV series, synthetic event-study demo endpoints (`/api/event-studies/sandbox-demo`), or `seed://` placeholder payloads in application code, seeders, APIs, dashboards, or database tables.
  - Fetch all entity metadata, CIKs, former names, filings, prices, and corporate actions from live internet sources (e.g., SEC EDGAR `company_tickers.json` & `submissions`, Yahoo Finance `yfinance`, official NSE/BSE endpoints) with immutable raw payloads saved via `RawPayloadStore`.
  - Integration and API tests must operate on real fetched market data in `pit_research_test` rather than hardcoded `Test Corp` / `SYNTH_*` / mocked HTTP payloads.
- **Test Database Isolation:** Any test or check invoking destructive Alembic commands (`downgrade base`) must explicitly bind `DATABASE_URL` to `TEST_DATABASE_URL` (`pit_research_test`), clear `get_settings.cache_clear()`, and restore the environment in `finally` so `pit_research` is never wiped.
- **Completed-Session Price Integrity:** Never flag an unclosed future trading session (`session_close_utc > retrieved_at`) as `MISSING_BAR`.
