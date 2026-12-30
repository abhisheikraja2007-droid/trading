# Phase 1 Final Release Report — Point-in-Time Data Foundation & Event Study Engine

- **Report Date (UTC):** `2026-12-30T00:25:00+00:00`
- **Repository:** `/home/abhisheik/Projects/Trading` (`main` at commit `9de0651`, 6 commits ahead of `origin/main`)
- **Database Engine:** MariaDB `13.1.2-MariaDB` (`mysql+pymysql://`, Alembic revision `0006_pillar5_event_study_results (head)`)
- **Release Gate Verdict:** **CORE PIPELINE IMPLEMENTED & VERIFIED** across all five pillars, FastAPI analytics dashboard, automated daily workflow, linter, strict type checks, wheel/sdist build, and `49/49` pytest suite (`pit_research_test` isolated DB); explicit external/runtime blockers documented in Sections 15–16 (`DALALOS_API_KEY` absent, delisted Yahoo/FDIC history gaps, headless Chrome DevTools `DevToolsActivePort` absent, sidecar schedule created disabled, remote push unauthenticated).

---

## 1. Executive Summary

Phase 1 delivers a cross-market (US + India) Point-in-Time (`PiT`) financial research foundation and event-study analytics engine built strictly around temporal integrity, look-ahead bias prevention, immutable entity identity, full source provenance, idempotent ingestion, and transparent missing-data reporting.

### Acceptance Summary by Domain

| Domain | Verification Status | Evidence Summary |
| :--- | :--- | :--- |
| **Pillar 1 — Temporal Database Schema** | **Implemented & Verified** | MariaDB `13.1.2-MariaDB` (`0001`–`0006`); `17` tables, `17` FKs, `11` unique keys, `41` `CHECK` constraints, `6` non-overlap triggers, `15` yearly `eod_prices` partitions. |
| **Pillar 2 — Exchange Calendars & Execution Mapper** | **Implemented & Verified** | `10,228` persisted session rows across `XNYS`, `XNAS`, `XNSE`, `XBOM` (`2020-01-01`..`2026-12-31`); DST, half-day, holiday, and exact-open boundary tests pass. |
| **Pillar 3 — Survivorship-Bias-Aware Universe** | **Implemented & Verified** | `SANDBOX_48_V1` seeded idempotently with `48` live-discovered entities (`20` active IN, `20` active US, `8` distressed/delisted); zero interval overlaps. |
| **Pillar 4 — Dual-Market Historical Ingestion** | **Verified (SEC / NSE / BSE / yfinance); Unverified (`DalalOS`)** | Live DB holds `18,839` filings (`7,351` BSE, `7,275` NSE, `4,213` SEC EDGAR), `49,282` OHLCV bars, and `244` corporate actions. `DalalOsProviderAdapter` blocked without `DALALOS_API_KEY`. |
| **Pillar 5 — Event Study Calculator (`T+0/1/5/30`)** | **Implemented & Verified** | `10,000` persisted rows (`2,500` events × 4 horizons, `41` entities) under `pillar5_v1.0.0`: `9,684` `COMPLETE`, `316` `INCOMPLETE` (flagging missing bars/actions instead of imputing zero). |
| **Analytics Dashboard & API (`FastAPI`)** | **API & HTML Verified; Live Browser Interactive Audit Blocked** | Live `127.0.0.1:8000` returns `/health` OK, `/api/event-studies/analytics` (`2,500` events, paginated), and `/` (`38,228` bytes HTML); `TestClient` + UI tests pass; headless Chrome `DevToolsActivePort` unavailable. |
| **Automated Daily PiT Workflow** | **CLI Workflow Verified; Scheduler Disabled** | `uv run pit ingest-daily` verified idempotently (`48` checked, `48` duplicates ignored, `0` alerts); sidecar cron `daily-pit-ingestion` (`0 6 * * *` `Asia/Kolkata`) initialized `DISABLED`. |
| **Quality Gate (`ruff` / `mypy` / `build` / `pytest`)** | **Passed** | `ruff`: 0 errors; `mypy src`: 42 files clean; `mypy --strict`: 4 worker/analytics files clean; `uv build`: sdist + wheel built; `uv run pytest -v`: `49 passed, 1 warning in 417.18s`. |

> [!NOTE]
> **Database Engine Substitution Notice:** Per [AGENTS.md](file:///home/abhisheik/Projects/Trading/AGENTS.md), this workspace enforces a permanent **MariaDB Engine Lock** (`mysql+pymysql://`) substituting for PostgreSQL + TimescaleDB: UTC `DATETIME(6)` columns replace `TIMESTAMPTZ`, `CHECK` constraints + `SIGNAL SQLSTATE '45000'` triggers replace `btree_gist` `EXCLUDE` constraints, and MariaDB yearly `PARTITION BY RANGE (YEAR(timestamp))` partitions on `eod_prices` replace TimescaleDB hypertables.

---

## 2. Architecture Overview

```mermaid
flowchart LR
  subgraph Sources["Live External Sources"]
    SEC["SEC EDGAR Submissions & Archives"]
    NSE["NSE Corporate Announcements & Archives"]
    BSE["BSE Announcements API"]
    YF["Yahoo Finance OHLCV & Splits/Dividends"]
    CAL["exchange_calendars + Official Holiday Feeds"]
    DAL["DalalOS MCP (Blocked: No API Key)"]
  end

  subgraph Core["PiT Core Packages (src/pit_research)"]
    CALMOD["calendars/: XNYS, XNAS, XNSE, XBOM + map_to_next_exec_session_open_utc"]
    UNIV["universe/: SANDBOX_48_V1 Discovery, Validation & Seeding"]
    ING["ingestion/: US EDGAR, India NSE/BSE/Yahoo, Daily Checkpoint Pipeline, Retry/Rate-Limit"]
    DB[("MariaDB pit_research: 17 Tables, 6 Triggers, 15 eod_prices Partitions")]
    ES["event_study/ & src/analytics/: HorizonEventStudyEngine (CAR / BHAR)"]
    API["api/: FastAPI Endpoints + Interactive Event Study Dashboard"]
  end

  CAL --> CALMOD --> ING
  SEC & NSE & BSE & YF --> ING --> DB
  DAL -.-> ING
  UNIV --> DB
  DB --> ES --> DB
  DB --> API
```

For full entity relationships, temporal validity semantics `[valid_from, valid_to)`, and ticker-reuse policy, see [architecture.md](file:///home/abhisheik/Projects/Trading/docs/architecture.md) and [DATA_PROVENANCE.md](file:///home/abhisheik/Projects/Trading/docs/DATA_PROVENANCE.md).

---

## 3. Implemented Modules

| Pillar / Area | Key Modules & Entry Points |
| :--- | :--- |
| **Database & ORM Contracts** | [models.py](file:///home/abhisheik/Projects/Trading/src/pit_research/db/models.py), [engine.py](file:///home/abhisheik/Projects/Trading/src/pit_research/db/engine.py), [repositories.py](file:///home/abhisheik/Projects/Trading/src/pit_research/db/repositories.py), [config.py](file:///home/abhisheik/Projects/Trading/src/pit_research/config.py) |
| **Exchange Calendars & Mapper** | [registry.py](file:///home/abhisheik/Projects/Trading/src/pit_research/calendars/registry.py), [execution_mapper.py](file:///home/abhisheik/Projects/Trading/src/pit_research/calendars/execution_mapper.py) |
| **Sandbox Universe (`SANDBOX_48_V1`)** | [live_discovery.py](file:///home/abhisheik/Projects/Trading/src/pit_research/universe/live_discovery.py), [seeder.py](file:///home/abhisheik/Projects/Trading/src/pit_research/universe/seeder.py), [seed_sandbox_universe.py](file:///home/abhisheik/Projects/Trading/scripts/seed_sandbox_universe.py) |
| **Dual-Market Ingestion & Resilience** | [us_edgar_worker.py](file:///home/abhisheik/Projects/Trading/src/ingestion/us_edgar_worker.py), [india_market_worker.py](file:///home/abhisheik/Projects/Trading/src/ingestion/india_market_worker.py), [sec_edgar.py](file:///home/abhisheik/Projects/Trading/src/pit_research/ingestion/sec_edgar.py), [india_market.py](file:///home/abhisheik/Projects/Trading/src/pit_research/ingestion/india_market.py), [market_prices.py](file:///home/abhisheik/Projects/Trading/src/pit_research/ingestion/market_prices.py), [daily_pipeline.py](file:///home/abhisheik/Projects/Trading/src/pit_research/ingestion/daily_pipeline.py), [contracts.py](file:///home/abhisheik/Projects/Trading/src/pit_research/ingestion/contracts.py), [retry.py](file:///home/abhisheik/Projects/Trading/src/pit_research/ingestion/retry.py), [quality.py](file:///home/abhisheik/Projects/Trading/src/pit_research/ingestion/quality.py) |
| **Event Study Analytics Engine** | [event_study.py](file:///home/abhisheik/Projects/Trading/src/analytics/event_study.py), [pillar5.py](file:///home/abhisheik/Projects/Trading/src/pit_research/event_study/pillar5.py), [horizon_service.py](file:///home/abhisheik/Projects/Trading/src/pit_research/event_study/horizon_service.py), [report.py](file:///home/abhisheik/Projects/Trading/src/pit_research/event_study/report.py) |
| **FastAPI Backend & Dashboard UI** | [app.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/app.py), [analytics_service.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/analytics_service.py), [dashboard.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/dashboard.py), [dashboard.html](file:///home/abhisheik/Projects/Trading/src/pit_research/api/dashboard.html), [cli.py](file:///home/abhisheik/Projects/Trading/src/pit_research/cli.py) |

---

## 4. Database Schema Inventory

Verified directly against live MariaDB `pit_research` (`17` tables at revision `0006_pillar5_event_study_results`):

- **Core Temporal & Price Tables:** `entities`, `entity_metadata_history`, `security_identifiers`, `universe_membership`, `corporate_actions`, `eod_prices` (yearly `RANGE (YEAR(timestamp))` across `15` partitions), `filings`
- **Calendar & Audit Tables:** `exchange_calendar`, `calendar_overrides`, `execution_mapping_audit`
- **Ingestion & Data-Quality Tables:** `ingestion_runs`, `ingestion_checkpoints`, `data_quality_audit`
- **Analytics Tables:** `event_study_runs`, `event_study_observations`, `event_study_results`
- **Migration Metadata:** `alembic_version`

### Migrations & Integrity Enforcement (`migrations/versions/`)

| Revision | Scope |
| :--- | :--- |
| [0001_initial_pit_schema.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0001_initial_pit_schema.py) | Core entities, temporal metadata/identifiers, corporate actions, partitioned `eod_prices`, `filings`, audit tables, overlap triggers |
| [0002_pillar1_spec_alignment.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0002_pillar1_spec_alignment.py) | Pillar 1 A–H spec alignment: `[valid_from, valid_to)` non-overlap triggers, `CHECK` constraints, `eod_prices` uniqueness & partitions |
| [0003_pillar2_exchange_calendar.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0003_pillar2_exchange_calendar.py) | `exchange_calendar`, `calendar_overrides`, `execution_mapping_audit` |
| [0004_universe_membership_basis.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0004_universe_membership_basis.py) | Explicit `membership_basis` distinguishing verified historical constituents vs selected research samples |
| [0005_pillar4_ingestion_audit.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0005_pillar4_ingestion_audit.py) | `ingestion_runs` and `ingestion_checkpoints` per-entity/domain audit tracking |
| [0006_pillar5_event_study_results.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0006_pillar5_event_study_results.py) | `event_study_results` with `(event_id, horizon_days, benchmark_id, calculation_version)` uniqueness & JSON quality flags |

Database-level structural integrity verified in MariaDB `information_schema`: `17` foreign keys, `11` unique constraints, `41` `CHECK` constraints, `6` non-overlap triggers (`trg_entity_meta_no_overlap_ins`, `trg_entity_meta_no_overlap_upd`, `trg_sec_id_no_overlap_ins`, `trg_sec_id_no_overlap_upd`, `trg_universe_no_overlap_ins`, `trg_universe_no_overlap_upd`), and `15` `eod_prices` partitions. Clean-DB `upgrade`/`downgrade`/`upgrade` verification runs exclusively against `pit_research_test`.

---

## 5. Exchange Calendar Coverage

Verified directly in live `exchange_calendar` covering `2020-01-01` through `2026-12-31`:

| Exchange | Timezone (IANA) | Total Rows | Trading Days | Half-Days | Regular Hours (Local) |
| :--- | :--- | ---: | ---: | ---: | :--- |
| `XBOM` (BSE) | `Asia/Kolkata` | `2,557` | `1,728` | `0` | `09:15–15:30 IST` |
| `XNSE` (NSE) | `Asia/Kolkata` | `2,557` | `1,728` | `0` | `09:15–15:30 IST` |
| `XNAS` (NASDAQ) | `America/New_York` | `2,557` | `1,759` | `14` | `09:30–16:00 ET` (half-days `13:00`) |
| `XNYS` (NYSE) | `America/New_York` | `2,557` | `1,759` | `14` | `09:30–16:00 ET` (half-days `13:00`) |

All `10,228` rows enforce `(exchange, session_date, session_type)` uniqueness and map `published_at_utc -> next_exec_session_open_utc` via `map_to_next_exec_session_open_utc()` under the exact-open-eligible invariant (`next_exec_session_open_utc >= published_at_utc`).

---

## 6. Sandbox Universe Inventory

Verified via `uv run pit validate-universe --universe-name SANDBOX_48_V1` and persisted artifacts under `reports/universe/` ([universe_inventory.csv](file:///home/abhisheik/Projects/Trading/reports/universe/universe_inventory.csv), [temporal_integrity.json](file:///home/abhisheik/Projects/Trading/reports/universe/temporal_integrity.json), [missing_identifiers.json](file:///home/abhisheik/Projects/Trading/reports/universe/missing_identifiers.json), [corporate_action_coverage.json](file:///home/abhisheik/Projects/Trading/reports/universe/corporate_action_coverage.json), [seed_execution.log](file:///home/abhisheik/Projects/Trading/reports/universe/seed_execution.log)):

- **Total Entities:** `48` (`0` duplicate entities, `0` overlapping identifier intervals, `0` overlapping metadata intervals)
- **Active India Cohort (`20`):** `HDFCBANK`, `ICICIBANK`, `SBIN`, `AXISBANK`, `KOTAKBANK`, `BAJFINANCE`, `RELIANCE`, `ONGC`, `TCS`, `INFY`, `HCLTECH`, `BHARTIARTL`, `ITC`, `HINDUNILVR`, `LT`, `MARUTI`, `M&M`, `SUNPHARMA`, `TITAN`, `TATASTEEL`
- **Active US Cohort (`20`):** `AAPL`, `MSFT`, `NVDA`, `GOOGL`, `META`, `AMZN`, `BRK.B`, `JPM`, `JNJ`, `UNH`, `XOM`, `PG`, `HD`, `CAT`, `LIN`, `NEE`, `AMT`, `V`, `LLY`, `PEP`
- **Distressed / Restructured / Delisted Cohort (`8`):**
  - **US (`4`):** `SIVB` (`DELISTED`), `FRC` (`ACQUIRED`), `BBBY` (`DELISTED`), `TWTR` (`ACQUIRED`)
  - **India (`4`):** `YESBANK` (`RECONSTRUCTED` — explicitly modeled via historical reconstruction without misclassifying as delisted), `DHFL` (`DELISTED`), `JETAIRWAYS` (`SUSPENDED`), `HDFC` (`MERGED`)
- **Identifier Completeness:** US SEC CIK coverage `24/24`; India ISIN coverage `21/24` (`DHFL`, `JETAIRWAYS`, `HDFC` omitted as historical ISINs are unverified in live free sources); US ISIN coverage `0/24` (SEC EDGAR submissions and Wikipedia S&P 500 tables do not publish ISINs — reported explicitly in [missing_identifiers.json](file:///home/abhisheik/Projects/Trading/reports/universe/missing_identifiers.json), never fabricated).
- **Live Corporate Actions in `corporate_actions` (`244` total):** `ACQUISITION` (`2`), `CASH_DIVIDEND` (`233`), `DELISTING` (`2`), `MERGER` (`1`), `RECONSTRUCTION` (`1`), `RESTRUCTURING` (`2`), `SPLIT` (`3`).

---

## 7. US Ingestion Coverage

Verified directly in live `pit_research` MariaDB & [coverage_report.json](file:///home/abhisheik/Projects/Trading/reports/ingestion/coverage_report.json):

- **Filings (`US/sec_edgar`):** `4,213` persisted filings spanning `2024-12-30T13:20:18Z` through `2026-12-29T14:24:27Z` across supported SEC form families (`10-K`, `10-Q`, `8-K`, Form `4`, `DEF 14A`, plus `25-NSE` / amendments). All SEC `acceptanceDateTime` values are normalized from ET to UTC (`published_at_utc`) separately from `reporting_period_end`.
- **OHLCV Prices (`XNAS` & `XNYS`):**
  - `XNAS`: `4,509` `RAW_UNADJUSTED` bars, `4,122` `SPLIT_AND_DIVIDEND_TOTAL_RETURN` bars (`8,631` total)
  - `XNYS`: `8,049` `RAW_UNADJUSTED` bars, `8,049` `SPLIT_AND_DIVIDEND_TOTAL_RETURN` bars (`16,098` total)
- **Known US Gaps (flagged transparently in [failure_report.json](file:///home/abhisheik/Projects/Trading/reports/ingestion/failure_report.json)):** `SIVB`, `BBBY`, `TWTR`, `FRC` carry `PARTIAL` SEC/yfinance checkpoints (`NO_SOURCE_RECORD` / `HISTORICAL_COVERAGE_UNAVAILABLE`); `FRC` was FDIC-regulated without SEC 10-K/10-Q/8-K filings, and delisted tickers purged on Yahoo Finance cannot provide full delisted EOD bars.

---

## 8. Indian Ingestion Coverage

Verified directly in live `pit_research` MariaDB & [coverage_report.json](file:///home/abhisheik/Projects/Trading/reports/ingestion/coverage_report.json):

- **Announcements:**
  - `IN/bse_india`: `7,351` announcements (`2024-12-29T13:16:42.943Z`..`2026-12-29T16:49:27.187Z`)
  - `IN/nse_india`: `7,275` announcements (`2024-12-30T03:38:55Z`..`2026-12-29T16:44:40Z`)
  - Source timestamps preserved with `Asia/Kolkata` attribution and normalized to `published_at_utc`.
- **OHLCV Prices (`XNSE` & `XBOM`):**
  - `XNSE`: `12,031` `RAW_UNADJUSTED` bars, `11,999` `SPLIT_AND_DIVIDEND_TOTAL_RETURN` bars (`24,030` total)
  - `XBOM`: `493` `RAW_UNADJUSTED` bars, `30` `SPLIT_AND_DIVIDEND_TOTAL_RETURN` bars (`523` total)
- **Known India Gaps:** `DHFL` and `HDFC` record `NO_SOURCE_RECORD` (filings) and `HISTORICAL_COVERAGE_UNAVAILABLE` (yfinance prices); `JETAIRWAYS` (`PARTIAL` / `NO_SOURCE_RECORD`) and `ONGC` (`PARTIAL` / `NO_SOURCE_RECORD`) flag partial yfinance history; `MARUTI` recorded 1 transient `bse_india` curl connection-reset failure (`SOURCE_INACCESSIBLE`) in run `08e3bc89-eebb-4f42-a752-70327baed87a` (later checkpoint health tracked alongside daily runs). `DalalOsProviderAdapter` remains `BLOCKED` / `UNVERIFIED` without `DALALOS_API_KEY`.

---

## 9. Point-in-Time Validation Results

1. **Automated Daily & Full Ingestion Idempotency:** Daily workflow [daily_summary_2026-12-30.md](file:///home/abhisheik/Projects/Trading/reports/ingestion/daily/daily_summary_2026-12-30.md) (`run_id` `f5bfbf86-65c1-4be3-aae2-dd918098f83e`) processed `48` newly retrieved filings against existing state with `0` inserts, `48` duplicates ignored, `0` rejections, and `0` alert conditions (`duration_seconds`: `103.23s`).
2. **Database Look-Ahead & Integrity Checks ([coverage_report.json](file:///home/abhisheik/Projects/Trading/reports/ingestion/coverage_report.json)):**
   - `db_filings_no_lookahead`: `PASS`
   - `db_filings_period_end_separation`: `PASS` (`0` filings substituting `reporting_period_end` as `published_at_utc`)
   - `db_ohlcv_entity_referential_integrity`: `PASS` (`0` orphan entities)
   - `db_exchange_sessions_populated`: `PASS` (`10,228` session rows)
   - `db_missing_ohlcv_audit`: `FAIL` (`WARNING`, `872` missing bars explicitly surfaced for delisted/suspended/gapped sessions — zero silent drops)
   - `db_ingestion_checkpoint_health`: `FAIL` (`ERROR`, `107 OK`, `10 PARTIAL`, `3 FAILED` out of `120` checkpoints in that batch — transparently surfaced)
3. **Pytest PiT Suite (`tests/ingestion/test_pit_integrity.py`):** All `4` integration integrity tests passed during the final `49/49` pytest run (timestamp normalization, look-ahead detection, two-run idempotency, structured failure classification).

---

## 10. Event-Study Methodology

- **Calculation Version & Engine:** `pillar5_v1.0.0` in [pillar5.py](file:///home/abhisheik/Projects/Trading/src/pit_research/event_study/pillar5.py) and [event_study.py](file:///home/abhisheik/Projects/Trading/src/analytics/event_study.py)
- **Event Anchoring (`T=0`):** Every event anchors strictly on `filings.next_exec_session_open_utc` across exchange trading sessions (never calendar days or `reporting_period_end`).
- **Return Basis (`T0_OPEN_TO_CLOSE_TK_CLOSE_TO_CLOSE_SIMPLE`):**
  - `T=0` return uses execution-session open-to-close: `R_i,0 = (Close_i,0 / Open_i,0) - 1`
  - `T+k` (`k >= 1`) returns use close-to-close across trading sessions: `R_i,t = (Close_i,t / Close_i,t-1) - 1`
  - Both security and benchmarks use `SPLIT_AND_DIVIDEND_TOTAL_RETURN` where present (preserving `RAW_UNADJUSTED` separately without double-adjusting splits).
- **Dual Benchmarks:** US equities map to S&P 500 (`^GSPC`) + SPDR sector ETF (`XLK`, `XLC`, `XLV`, `XLE`, `XLF`, `XLI`, `XLB`, `XLP`, `XLU`, `XLY`, `XLRE`); India equities map to Nifty 50 (`^NSEI`) + Nifty sectoral index (`NIFTY FINANCIAL SERVICES`, `NIFTY IT`, `NIFTY OIL & GAS`, `NIFTY AUTO`, `NIFTY PHARMA`, `NIFTY FMCG`, `NIFTY METAL`, `NIFTY INFRASTRUCTURE`, `NIFTY CONSUMER DURABLES`, `NIFTY 50`).
- **Persisted Outputs:** `10,000` rows in `event_study_results` (`2,500` events × horizons `0, 1, 5, 30` across `41` entities): `9,684` `COMPLETE` (`^GSPC`: `884` `XNAS` + `1,012` `XNYS` complete; `^NSEI`: `3,908` `XBOM` + `3,880` `XNSE` complete), `316` `INCOMPLETE` (`164` `XBOM`, `152` `XNSE` flagged with `missing_price_data` / corporate action flags instead of zero-imputation).

---

## 11. CAR / BHAR Mathematical Verification

Abnormal returns, Cumulative Abnormal Returns (`CAR`), and Buy-and-Hold Abnormal Returns (`BHAR`) are computed and persisted in separate columns (`market_adjusted_ar`, `sector_adjusted_ar`, `market_car`, `sector_car`, `market_bhar`, `sector_bhar`) and never treated as interchangeable:

$$AR_{i,t} = R_{i,t} - R_{\text{benchmark},t}, \qquad CAR(T_0, T_k) = \sum_{t=0}^{k} AR_{i,t}$$

$$BHAR(T_0, T_k) = \prod_{t=0}^{k} (1 + R_{i,t}) - \prod_{t=0}^{k} (1 + R_{\text{benchmark},t})$$

Verified summary metrics from live DB / [event_study_summary.json](file:///home/abhisheik/Projects/Trading/reports/analytics/event_study_summary.json) and [validation_report.md](file:///home/abhisheik/Projects/Trading/reports/analytics/validation_report.md) (`2,421` complete events per horizon out of `2,500`):

| Horizon | Complete Market | Complete Sector | Mean Market CAR | Mean Market BHAR | Mean Sector CAR | Mean Sector BHAR | Corp Actions | Missing Price |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `T+0` | `2,421` | `2,421` | `-0.000109` | `-0.000109` | `-0.000165` | `-0.000165` | `12` | `79` |
| `T+1` | `2,421` | `2,421` | `0.000685` | `0.000674` | `0.000203` | `0.000187` | `23` | `79` |
| `T+5` | `2,421` | `2,421` | `0.004596` | `0.004691` | `0.001371` | `0.001370` | `172` | `79` |
| `T+30` | `2,421` | `2,421` | `0.008620` | `0.008727` | `0.006109` | `0.006520` | `473` | `79` |

---

## 12. Automated Test Results & Static Verification

All checks executed against the current workspace after final edits (`pit_research_test` isolated DB for all destructive/migration tests):

| Check Command | Outcome | Observed Result |
| :--- | :--- | :--- |
| `uv run ruff check src tests migrations scripts` | **PASS** | `All checks passed!` |
| `uv run mypy src` | **PASS** | `Success: no issues found in 42 source files` |
| `uv run mypy --strict src/analytics/event_study.py src/analytics/__init__.py src/ingestion/us_edgar_worker.py src/ingestion/india_market_worker.py` | **PASS** | `Success: no issues found in 4 source files` |
| `uv build` | **PASS** | Built `dist/pit_research-0.1.0.tar.gz` and `dist/pit_research-0.1.0-py3-none-any.whl` |
| `uv run pytest -v` | **PASS** | **`49 passed, 1 warning in 417.18s (0:06:57)`** (unit + API + schema + calendar + sandbox + horizon event study + live PiT ingestion integrity; Starlette `httpx` deprecation warning only) |

---

## 13. Frontend Verification

- **Implemented UI & API:** [app.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/app.py), [analytics_service.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/analytics_service.py), [dashboard.html](file:///home/abhisheik/Projects/Trading/src/pit_research/api/dashboard.html), and standalone `/generative_ui` widget [event_study_dashboard.html](file:///home/abhisheik/.gemini/antigravity/brain/a6eeb39d-d7ce-4133-bdf4-852192795654/event_study_dashboard.html).
- **Live Server Verification (`task-1233` on `http://127.0.0.1:8000`):**
  - `GET /health` -> `HTTP 200` `{"status":"ok","database_connected":true,...}`
  - `GET /api/event-studies/analytics?limit=2` -> `HTTP 200` returning `"source":"mariadb"`, `"total_events":2500`, `"total_pages":100`, market/cohort/filing-type filter facets.
  - `GET /` -> `HTTP 200`, `38,228` bytes dark-themed HTML dashboard.
  - Automated API + DOM tests in [test_api.py](file:///home/abhisheik/Projects/Trading/tests/unit/test_api.py) passed within the `49/49` pytest suite (`FastAPI TestClient`, pagination, filters, missing-data incomplete flags, event detail side-panel payload).
- **Unverified Aspect:** Interactive headless Chrome DevTools browser visual click-through remains **UNVERIFIED** due to missing Chrome remote-debugging socket (`/home/abhisheik/.config/google-chrome/DevToolsActivePort` absent).

---

## 14. Performance Observations

- **Full `SANDBOX_48_V1` Historical Backfill (`08e3bc89-eebb-4f42-a752-70327baed87a`):** `318.15s` across `48` entities (`35` HTTP batches tracked under SEC 10 req/s / NSE / BSE rate limits; `18,839` filings, `41,947` OHLCV bars, `206` corporate actions).
- **Daily Incremental Idempotent Run (`f5bfbf86-65c1-4be3-aae2-dd918098f83e`):** `103.23s` across all `48` entities with checkpoint deduplication (`48` checked, `48` duplicates ignored).
- **Full Pytest Regression + Live Ingestion Integrity Suite:** `417.18s` (`6m 57s`) for all `49` tests including live SEC/NSE/BSE/yfinance two-pass idempotency checks and isolated MariaDB schema rebuild tests.
- **Query Scaling:** `eod_prices` yearly MariaDB range partitions (`15` partitions) and indexed `(entity_id, timestamp)` + `(event_id, horizon_days, benchmark_id, calculation_version)` keys keep `2,500`-event paginated dashboard queries responsive (`page_size=25`).

---

## 15. Known Limitations

1. **Research Sample vs. Historical Index Membership:** Per `SANDBOX_48_V1` `membership_basis`, `48` entities represent a reproducible survivorship-bias-aware research sample rather than a full historical point-in-time constituent reconstruction of the S&P 500 or Nifty 50.
2. **US ISIN Gaps (`0/24`):** Free SEC EDGAR submissions and Wikipedia S&P 500 sources do not publish US ISINs; `security_identifiers.isin` remains `NULL` for US entities until an authoritative paid/OpenFIGI/CUSIP-to-ISIN mapping feed is connected.
3. **India Distressed Historical Coverage:** Free Yahoo Finance (`yfinance`) and public exchange APIs lack complete historical OHLCV bars or corporate announcements for delisted `DHFL` and merged `HDFC`, and partial history for `JETAIRWAYS` and delisted US entities (`SIVB`, `FRC`, `BBBY`, `TWTR`).
4. **MariaDB Engine Substitution:** Implemented on MariaDB `13.1.2-MariaDB` per workspace guardrail rather than PostgreSQL + TimescaleDB (`ts_hypertable` / `btree_gist`).

---

## 16. Outstanding Blockers

| Blocker | Impact | Status / Action Required |
| :--- | :--- | :--- |
| **`DALALOS_API_KEY` not configured** | `DalalOsProviderAdapter` (`mcp.dalalos.in/v1`) cannot run live; Indian market relies on `nse_india`, `bse_india`, and `yfinance` | **UNVERIFIED (Blocked)** — Provide valid commercial `DALALOS_API_KEY` in `.env` when ready to enable |
| **Delisted US/IN price & FDIC filing gaps** | `SIVB`, `FRC`, `BBBY`, `TWTR`, `DHFL`, `HDFC`, `JETAIRWAYS` have incomplete bars/filings; `316` event-study rows marked `INCOMPLETE` | **External Data Constraint** — Preserved transparently; requires historical vendor feed (CRSP/CMIE Prowess) if full delisted ticks are needed |
| **Chrome DevTools `DevToolsActivePort` missing** | Browser subagent visual click-through in live Chrome could not attach | **Environment Blocker** — Start Chrome with `--remote-debugging-port` or inspect `http://127.0.0.1:8000/` manually |
| **Scheduled Automation Disabled (`sidecar.json`)** | `daily-pit-ingestion` (`0 6 * * *` `Asia/Kolkata`) was created `DISABLED` and sidecar manager returned `failed_precondition` | **Pending User Activation** — Enable automation in Antigravity scheduler UI or run `uv run pit ingest-daily` manually |
| **GitHub Remote Push Auth** | `main` is 6 commits ahead of `origin/main`; remote push requires interactive GitHub credentials | **Pending User Authorization** — Do not push without explicit user instruction/credentials |

---

## 17. Git & Security Change Summary

- **Security & Config Hygiene:** `.env` is excluded by [.gitignore](file:///home/abhisheik/Projects/Trading/.gitignore) and verified **not tracked** (`git ls-files`); `rg` secret scan across `src/`, `docs/`, `reports/`, `tests/`, `scripts/`, `migrations/`, and [.env.example](file:///home/abhisheik/Projects/Trading/.env.example) found **0 hardcoded passwords or API keys** (all runtime credentials parameterized via [environment.md](file:///home/abhisheik/Projects/Trading/docs/environment.md)).
- **Commit History (`HEAD` `9de0651`, 6 commits ahead of `origin/main` `fb75dbb`):**
  - `4621e8e` `feat(ingestion): implement Pillar 4 dual-market PiT ingestion and verification`
  - `480a9d2` `feat(analytics): implement Pillar 5 PiT horizon event study engine and validation`
  - `f3f3cc5` `feat(api): build interactive Event Study Analytics dashboard and paginated API`
  - `edeebbc` `chore(rules): persist permanent PiT engineering constitution (Rules 1-12)`
  - `9c4f4d0` `feat(ingestion): add daily checkpoint-aware PiT workflow and audit reports`
  - `9de0651` `chore(reports): record idempotent daily ingestion summary`
- **Scope Since `origin/main` (`fb75dbb`..`9de0651`):** `49` files changed (`14,645` insertions, `676` deletions).
- **Current Uncommitted Workspace Changes (awaiting explicit user commit/push authorization):**
  - Modified: [event_study_summary.json](file:///home/abhisheik/Projects/Trading/reports/analytics/event_study_summary.json) and [validation_report.md](file:///home/abhisheik/Projects/Trading/reports/analytics/validation_report.md) (updated to reflect the `2,500`-event / `10,000`-row persisted DB state)
  - Untracked: [PHASE_1_FINAL_RELEASE_REPORT.md](file:///home/abhisheik/Projects/Trading/reports/PHASE_1_FINAL_RELEASE_REPORT.md) (this report) and gitignored build artifacts in `dist/`

---

## 18. Reproduction Instructions

1. **Configure Environment:** Copy [.env.example](file:///home/abhisheik/Projects/Trading/.env.example) to `.env` and populate MariaDB credentials (`DATABASE_URL`, `TEST_DATABASE_URL`), `SEC_USER_AGENT`, and optional `DALALOS_API_KEY`.
2. **Apply Schema Migrations:**
   ```bash
   uv run pit db-migrate
   ```
3. **Sync Exchange Calendars (`XNYS`, `XNAS`, `XNSE`, `XBOM`):**
   ```bash
   uv run pit sync-calendars
   ```
4. **Seed & Validate `SANDBOX_48_V1` Universe:**
   ```bash
   uv run pit seed-universe
   uv run pit validate-universe --universe-name SANDBOX_48_V1
   ```
5. **Run Dual-Market Ingestion (or Daily Incremental Update) & Data-Quality Checks:**
   ```bash
   uv run pit ingest-us
   uv run pit ingest-in
   uv run pit ingest-daily
   uv run pit verify-dq
   ```
6. **Run Pillar 5 Horizon Event Study (`T+0`, `T+1`, `T+5`, `T+30`) & Launch Dashboard:**
   ```bash
   uv run pit run-horizon-study --limit 2500 --max-event-date 2026-10-15 --no-sync-benchmarks
   uv run pit serve
   ```
   Dashboard URL: `http://127.0.0.1:8000/` (API docs: `http://127.0.0.1:8000/docs`).
7. **Run Full Verification Suite (against isolated `pit_research_test`):**
   ```bash
   uv run ruff check src tests migrations scripts
   uv run mypy src
   uv run mypy --strict src/analytics/event_study.py src/analytics/__init__.py src/ingestion/us_edgar_worker.py src/ingestion/india_market_worker.py
   uv build
   uv run pytest -v
   ```
