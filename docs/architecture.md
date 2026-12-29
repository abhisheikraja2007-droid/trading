# System Architecture (MariaDB Edition)

## Overview

The platform enforces Point-in-Time (PiT) financial data integrity across five layered modules on **MariaDB (`13.1.2-MariaDB`, InnoDB, `utf8mb4`)**:

1. **Temporal Schema (`src/pit_research/db` & `migrations/`):**
   - Session-enforced UTC (`SET time_zone = '+00:00'`) and `STRICT_ALL_TABLES` SQL mode.
   - `UtcDateTime` stores microsecond-precision `DATETIME(6)` in UTC (avoiding Y2038 `TIMESTAMP` bounds).
   - Immutable `entities` registry with `CHAR(36)` UUID primary keys (`entity_id` independent of ticker or legal name), lifecycle status (`ACTIVE`, `DELISTED`, `MERGED`, `ACQUIRED`, `SUSPENDED`, `RECONSTRUCTED`), and indexes on `(country)`, `(sector)`, and `(status)`.
   - `entity_metadata_history` preserves full Point-in-Time `[valid_from, valid_to)` company metadata so historical queries never leak current names/sectors.
   - `security_identifiers` (`identifier_id`, `entity_id`, `isin`, `ticker`, `cik`, `exchange`, `valid_from`, `valid_to`, `created_at`) enforces half-open `[valid_from, valid_to)` intervals via `CHECK (valid_to IS NULL OR valid_to > valid_from)` and MariaDB `BEFORE INSERT`/`BEFORE UPDATE` `SIGNAL SQLSTATE '45000'` triggers preventing overlapping `(ticker, exchange)`, `(isin, exchange)`, `cik`, and `(entity_id, exchange)` assignments while allowing same-ticker listings on distinct exchanges and immediate post-delisting reuse (`valid_from >= valid_to`).
   - `corporate_actions` preserves `announced_at`, `effective_at`, `source_published_at`, `split_ratio`, `previous_entity_id`, `successor_entity_id`, and `metadata` (`JSON`) across splits, reverse splits, mergers, demergers, acquisitions, spin-offs, face-value changes, reconstructions, and restructuring events without mutating raw price history.
   - `eod_prices` uses MariaDB `PARTITION BY RANGE (YEAR(timestamp))` for yearly time-series pruning (no retention deletion), keyed by `(entity_id, exchange, timestamp, adjustment_method)`.
   - `filings` enforces `(source_provider, source_record_id)` and `(source_provider, accession_number)` uniqueness and `next_exec_session_open_utc >= published_at_utc`.
2. **Exchange Calendars & Execution Mapping (`src/pit_research/calendars`):**
   - Materializes `XNYS`, `XNAS` (`America/New_York`) and `XNSE`, `XBOM` (`Asia/Kolkata`) sessions from `exchange_calendars` layered with `calendar_overrides`.
3. **Survivorship-Bias-Free Universe (`src/pit_research/universe`):**
   - Deterministic UUID5 seeder covering US and Indian equities including delisted (`TWTR`, `SIVB`), merged (`HDFC`, `MINDTREE`), and renamed (`FB` → `META`) securities.
4. **Dual-Market Ingestion & Quality (`src/pit_research/ingestion`):**
   - `SecEdgarWorker`, `IndiaMarketWorker`, `YahooFinancePriceProvider`, and `DataQualityVerifier`.
5. **Event Study Engine & Visualization (`src/pit_research/event_study`, `src/pit_research/api`):**
   - Computes Market Model (OLS), Market-Adjusted, and Mean-Adjusted AR, CAR, and BHAR with `t=0` aligned to `next_exec_session_open_utc`, served via FastAPI + dark-theme Plotly dashboard (`/`).

## Entity-Relationship Schema Diagram

```mermaid
erDiagram
    entities ||--o{ entity_metadata_history : "has PiT metadata"
    entities ||--o{ security_identifiers : "assigned over [valid_from, valid_to)"
    entities ||--o{ corporate_actions : "subject of"
    entities ||--o{ corporate_actions : "previous_entity_id / successor_entity_id"
    entities ||--o{ eod_prices : "has partitioned EOD bars"
    entities ||--o{ universe_membership : "included/delisted over [valid_from, valid_to)"
    entities ||--o{ filings : "files"
    entities ||--o{ data_quality_audit : "audited"
    entities ||--o{ event_study_runs : "benchmark"
    filings ||--o{ event_study_observations : "event anchor"
    event_study_runs ||--o{ event_study_observations : "contains"
```

## Entity Lifecycle & Ticker Reuse Policy

- **Entity Identity:** `entity_id` is an immutable UUID assigned at entity creation; legal name or ticker changes update `entity_metadata_history` / `security_identifiers` intervals and `entities.updated_at` without ever mutating `entity_id`.
- **Delisting & Ticker Reuse:** On delisting, the outgoing entity's `(ticker, exchange)` interval closes at `valid_to = T_delist` (half-open `[valid_from, T_delist)`). A new entity may reuse `(ticker, exchange)` only at `valid_from >= T_delist`; any simultaneous overlap (`A.valid_from < B.valid_to AND B.valid_from < A.valid_to`) is rejected at the MariaDB trigger layer (`SQLSTATE '45000'`).
