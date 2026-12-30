# Phase 2 Architecture — Deterministic Governance, Forensic & Macro Intelligence Layer

- **Database Engine:** MariaDB `13.1.2-MariaDB` (`mysql+pymysql://`, InnoDB, `utf8mb4_unicode_ci`, `time_zone='+00:00'`)
- **Alembic Revision:** `0007_phase2_core` (extends `0006_pillar5_event_study_results`)
- **Open-Ended Application-Time Sentinel:** `9999-12-31 23:59:59.999999` UTC (`OPEN_ENDED_VALID_TO`)

## 1. MariaDB Application-Time Period Schema (`0007_phase2_core`)

New temporal interval tables use native MariaDB Application-Time Periods with `DATETIME(6) NOT NULL` boundaries:

- `forensic_rule_versions`: `PERIOD FOR app_period (valid_from, valid_to)` + `UNIQUE KEY uq_forensic_rule_no_overlap (rule_id, app_period WITHOUT OVERLAPS)`.
- `entity_macro_exposure`: `PERIOD FOR app_period (valid_from, valid_to)` + `UNIQUE KEY uq_macro_exp_no_overlap (entity_id, factor_id, window_sessions, calculation_version, app_period WITHOUT OVERLAPS)`.

MariaDB disallows `INSERT ... ON DUPLICATE KEY UPDATE` (Error `1235`) on tables carrying `WITHOUT OVERLAPS`, so repository upserts ([repositories.py](file:///home/abhisheik/Projects/Trading/src/pit_research/phase2/repositories.py)) perform transactional ORM `SELECT -> UPDATE / INSERT` while MariaDB natively enforces non-overlapping temporal periods on `INSERT` and `UPDATE`.

## 2. Pillar 1 — Cross-Market Deterministic Forensic Engine

- **Rules Registry ([rules.py](file:///home/abhisheik/Projects/Trading/src/pit_research/forensics/rules.py), [india_detectors.py](file:///home/abhisheik/Projects/Trading/src/pit_research/forensics/india_detectors.py)):** Versioned rules covering SEC Form `NT` / statutory delays, `8-K Item 4.02` non-reliance/restatements, `8-K Item 4.01` auditor changes, `25-NSE` / going-concern notices, SEC XBRL `companyfacts` total accruals/leverage/receivables jumps, `Form 4` clusters, and India SEBI Reg 33 delays, statutory auditor resignations/qualifications, promoter pledge/SAST encumbrances, credit rating downgrades/NCLT/insolvency, and KMP/SEBI governance orders.
- **Anti-Lookahead & Provenance (`forensic_flags`):** Every triggered flag links 1:1 to `published_at_utc`, `next_exec_session_open_utc >= published_at_utc`, `source_provider`, `source_record_id`, `raw_payload_reference`, and `payload_sha256`. Missing XBRL CompanyFacts (e.g., FDIC-regulated entities) emit `INDETERMINATE_MISSING_DATA`; zero-filing entities emit diagnostics with zero fabricated flags.

## 3. Pillar 2 — Temporal Macro Exposure Engine

- **Zero-Key Public Factor Adapters ([providers.py](file:///home/abhisheik/Projects/Trading/src/pit_research/macro/providers.py)):** `YahooMacroAdapter` (`^TNX`, `^IRX`, `^VIX`, `^GSPC`, `USDINR=X`, `DX-Y.NYB`, `BZ=F`, `^NSEI`, `^INDIAVIX`) and `FredPublicCsvAdapter` (`BAMLH0A0HYM2`, `CPIAUCSL` with publication lag separation between `observation_date` and `published_at_utc`).
- **Rolling Statistical Exposure ([exposure_engine.py](file:///home/abhisheik/Projects/Trading/src/pit_research/macro/exposure_engine.py)):** Computes rolling 60-session and 120-session OLS correlation, beta, standard error, t-statistic, two-sided p-value (`scipy.stats.t.sf`), and $R^2$ using strictly observations with `published_at_utc <= snapshot_utc`.

## 4. Pillar 3 — Purged Walk-Forward Predictive Validation

- **Strictly Lagged Feature Matrix ([features.py](file:///home/abhisheik/Projects/Trading/src/pit_research/predictive/features.py)):** Computes `prior_flag_count`, `prior_high_crit_flags`, pre-event trailing 20-session return and volatility (`trade_date < event_anchor_date`), PiT `entity_macro_exposure` betas (`valid_from <= event_anchor_utc < valid_to`), and market/form flags, asserting `max_source_ts_utc <= event_anchor_utc`.
- **Expanding Purged Folds & Leakage Audit ([walk_forward.py](file:///home/abhisheik/Projects/Trading/src/pit_research/predictive/walk_forward.py)):** Enforces chronological ordering, `purge_sessions >= horizon_days`, `embargo_sessions >= 30`, train-only feature standardization, `OLS_LINEAR` (`market_car_t5`, `market_car_t30`) + `LOGIT_BINARY` (`dir_t5`, `dir_t30`) baselines, and persists automated `LeakageAuditReport` diagnostics.
