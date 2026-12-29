---
name: mariadb-pit-pipeline
description: >-
  Run, migrate, ingest live US/India market data, verify data quality, and serve
  the MariaDB-backed Point-in-Time financial research platform. Use when setting up,
  debugging, migrating, or testing the Trading workspace pipeline.
---

# MariaDB PiT Pipeline Runbook

## Prerequisites

1. Ensure `.env` sets `DATABASE_URL` and `TEST_DATABASE_URL` (`mysql+pymysql://...`) pointing to separate databases (`pit_research` and `pit_research_test`), plus a valid `SEC_USER_AGENT`.
2. Ensure MariaDB enforces `SET time_zone = '+00:00'` and `STRICT_ALL_TABLES` (handled automatically in `src/pit_research/db/engine.py`).

## Standard Verification Sequence

1. Run static checks:
   `uv run ruff check src tests migrations && uv run mypy src`
2. Migrate both databases:
   `uv run pit db-migrate`
   `DATABASE_URL=<TEST_DATABASE_URL> uv run alembic upgrade head`
3. Run full unit and live MariaDB integration suite:
   `uv run pytest -v`
4. Populate real calendars, live internet entities, US/IN market data, and run DQ + Event Study:
   `uv run pit sync-calendars`
   `uv run pit seed-universe`
   `uv run pit ingest-us --lookback-days 730`
   `uv run pit ingest-in --lookback-days 730`
   `uv run pit verify-dq`
5. Launch dashboard and verify live DB mode:
   `uv run pit serve`
   Verify `GET http://127.0.0.1:8000/health` returns `"database_connected": true` and `GET /api/universe` returns `"source": "mariadb"`.
