---
description: Permanent engineering constitution, MariaDB lock, Point-in-Time integrity, and verification guardrails for the PiT financial research platform.
---

# PiT Financial Research Platform Guardrails & Engineering Rules

## Platform Database & Isolation Guardrails

- **Database Engine Lock (MariaDB):** Always implement and maintain all database schemas, migrations, triggers, upserts, and queries for **MariaDB** (`mysql+pymysql://`, UTC `DATETIME(6)`, `CHECK` + `SIGNAL SQLSTATE '45000'` overlap triggers, yearly `PARTITION BY RANGE` on `eod_prices`), even if future prompts or specifications reference PostgreSQL or TimescaleDB by name.
- **Test Database Isolation:** Any test or check invoking destructive Alembic commands (`downgrade base`) must explicitly bind `DATABASE_URL` to `TEST_DATABASE_URL` (`pit_research_test`), clear `get_settings.cache_clear()`, and restore the environment in `finally` so `pit_research` is never wiped.
- **Completed-Session Price Integrity:** Never flag an unclosed future trading session (`session_close_utc > retrieved_at`) as `MISSING_BAR`.

## Permanent Engineering Constitution (Rules 1–12)

### RULE 1 — TEMPORAL INTEGRITY
- Never use naive `datetime` objects anywhere in backend, calendar, ingestion, or analytics code.
- Persist all timestamps in UTC (`DATETIME(6)` via `UtcDateTime`).
- Use explicit IANA timezone identifiers (`America/New_York`, `Asia/Kolkata`, etc.) for all market-local conversions; never hardcode fixed offsets (such as `-05:00` or `-04:00`).

### RULE 2 — NO LOOK-AHEAD BIAS
- Never use `reporting_period_end` or document reporting dates as filing availability (`published_at_utc`).
- Never use current ticker or entity metadata mappings for historical queries; resolve via `[valid_from, valid_to)` half-open intervals as of the historical timestamp.
- Never use current index membership as historical index membership without verifying historical membership dates (`membership_basis` must distinguish verified historical constituents from current constituents or selected research samples).

### RULE 3 — IDENTIFIER IMMUTABILITY
- Entity UUIDs (`entities.entity_id`) are permanent and independent of ticker symbols or legal names.
- Ticker changes, company renamings, mergers, demergers, reconstructions, and delistings must be modeled temporally using non-overlapping `[valid_from, valid_to)` intervals and `corporate_actions` links (`previous_entity_id`, `successor_entity_id`).

### RULE 4 — DATA PROVENANCE
- Every externally sourced record must retain traceable source attribution and retrieval metadata (`source_provider`, `source_record_id`, `source_published_at`, `source_timezone`, `retrieved_at`, `raw_payload_reference` / `payload_sha256` in `RawPayloadStore`, and `processing_version`).

### RULE 5 — NO FABRICATED DATA
- Never invent historical prices, identifiers (ISINs, CIKs, BSE scrip codes), announcements, filing timestamps, exchange holidays, corporate actions, or synthetic API/demo endpoints (`/api/event-studies/sandbox-demo`, `seed://`, `Test Corp`, `SYNTH_*`).
- Fetch all external market, filing, and entity metadata from live internet sources (`sec_edgar`, `nse_india`, `bse_india`, `nse_archives`, `yfinance`, `fdic`, `wikipedia`, `exchange_calendars`), isolating synthetic fixtures strictly inside isolated mathematical unit tests.

### RULE 6 — IDEMPOTENCY
- Every ingestion, seeding, migration, and analytics persistence process must be safe to rerun repeatedly without creating duplicate logical records or corrupting existing state, enforced via deterministic identifiers, database `UNIQUE` constraints, and transactional upserts.

### RULE 7 — TEST-FIRST FINANCIAL LOGIC
- Temporal mapping, exchange-calendar boundaries (DST, holidays, half-days, exact session-open boundaries), corporate action adjustments, abnormal returns (`AR`, `CAR`, `BHAR`), and benchmark alignment must have automated unit and integration tests.

### RULE 8 — NO SILENT DATA LOSS
- Missing records, delistings, trading suspensions, unsupported identifiers, API blocks, and incomplete event windows must be explicitly flagged using structured status fields (`ingestion_checkpoints`, `data_quality_audit`, `event_study_results.result_status`, `data_quality_flags`, missing-identifier reports) — never silently dropped or imputed as zero returns.

### RULE 9 — DOCUMENTED MATHEMATICS
- `CAR` (`SUM(AR_i,t)`) and `BHAR` (`PROD(1 + R_i,t) - PROD(1 + R_benchmark,t)`) must be computed and stored separately and never labeled or treated as interchangeable.
- Explicitly document return basis (`SIMPLE` vs `LOG`), `T=0` vs `T+k` indexing, price adjustment methodology (`RAW_UNADJUSTED` vs `SPLIT_AND_DIVIDEND_TOTAL_RETURN`), and prevent split double-adjustment.

### RULE 10 — CHANGE CONTROL
- Inspect `git diff` (`/diff`) before declaring any module complete.
- Require passing `ruff`, `mypy`, and automated `pytest` tests before committing changes; use Conventional Commits (`feat`, `fix`, `refactor`, `chore`).

### RULE 11 — AGENT COORDINATION
- Agents must respect shared interfaces (`contracts.py`, `retry.py`), database contracts (`db/models.py`, `db/repositories.py`), and Alembic migration ownership (`0001`–`0006`+); avoid concurrent edits to shared schema/migration files without board coordination.

### RULE 12 — COMPLETION HONESTY
- Never claim successful implementation, 100% data coverage, or passing checks without actual verified command outputs, migration logs, test runs after the final edit, and explicit reporting of any external blockers or unavailable records.

### PHASE 2 — FORENSIC, MACRO & PREDICTIVE GUARDRAILS
- **MariaDB Application-Time Periods:** Phase 2 temporal tables (`forensic_rule_versions`, `entity_macro_exposure`) MUST use `PERIOD FOR app_period (valid_from, valid_to)` and `UNIQUE (..., app_period WITHOUT OVERLAPS)` with `DATETIME(6) NOT NULL` and open-ended upper sentinel `9999-12-31 23:59:59.999999` UTC.
- **Deterministic Forensic Traceability:** Every `forensic_flags` row must trace to immutable filing/XBRL/disclosure evidence (`source_provider`, `source_record_id`, `raw_payload_reference`, `payload_sha256`, `published_at_utc`, `next_exec_session_open_utc >= published_at_utc`); never synthesize flags for distressed companies.
- **Macro & Rolling Look-Ahead Prevention:** Separate `observation_date` from `published_at_utc` in `macro_factor_observations`; rolling macro betas and correlations at `as_of_utc` may only read observations available on or before `as_of_utc`.
- **Purged Walk-Forward Validation:** Preserve strict chronological ordering across folds with `purge_sessions >= horizon_days` and `embargo_sessions >= 30`; reject any feature or prediction with `features_as_of_utc > event_anchor_utc`.
