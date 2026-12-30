---
description: Permanent engineering constitution (Rules 1-35), MariaDB lock, Point-in-Time integrity, and Phase 1/Phase 2 verification guardrails for the PiT financial research platform.
---

# PiT Financial Research Platform Guardrails & Engineering Rules

## Platform Database & Isolation Guardrails (Rules 1–6)

1. **MariaDB Only:** MariaDB (`mysql+pymysql://`, UTC `DATETIME(6)`, `SET time_zone = '+00:00'`, `STRICT_ALL_TABLES`) is the sole approved relational database engine, even if external specs mention PostgreSQL or TimescaleDB. Bind destructive tests strictly to `TEST_DATABASE_URL` (`pit_research_test`), clear `get_settings.cache_clear()`, and restore env vars in `finally` so `pit_research` is never wiped.
2. **No PostgreSQL or TimescaleDB SQL:** Never generate PostgreSQL-only types or clauses (`TIMESTAMPTZ`, `JSONB`, `btree_gist`, `EXCLUDE USING GIST`, `create_hypertable`).
3. **Verify MariaDB Version First:** Verify the installed MariaDB server version before introducing advanced temporal syntax or DDL features.
4. **Application-Time Periods:** Phase 2 temporal tables (`forensic_rule_versions`, `entity_macro_exposure`, `macro_rolling_exposures`) use MariaDB `PERIOD FOR app_period (valid_from, valid_to)` and `UNIQUE (..., app_period WITHOUT OVERLAPS)` where supported by the verified MariaDB version.
5. **Open-Ended Sentinel Timestamp:** Use `DATETIME(6) NOT NULL` with open-ended upper sentinel `9999-12-31 23:59:59.999999` UTC for MariaDB Application-Time Periods (and preserve `NULL` `valid_to` only where existing Phase 1 contracts require it).
6. **Preserve Phase 1 Contracts:** Preserve existing Phase 1 migrations (`0001`+), foreign keys, `CHECK` + `SIGNAL SQLSTATE '45000'` overlap triggers, yearly `PARTITION BY RANGE` on `eod_prices`, and permanent `entities.entity_id` UUIDs.

## Forensic Intelligence Guardrails (Rules 7–12)

7. **Immutable Source Evidence:** Every `forensic_flags` record must retain traceable lineage (`source_provider`, `source_record_id`, `raw_payload_reference`, `payload_sha256` via `RawPayloadStore`, `published_at_utc`, `next_exec_session_open_utc >= published_at_utc`).
8. **Deterministic & Versioned Detectors:** Every forensic detector must be deterministic and record `detector_version` and `rule_version`.
9. **Indicator, Not Proof:** Treat and label forensic flags strictly as deterministic governance/disclosure indicators, never as confirmed legal or accounting findings of misconduct.
10. **No Fabricated Flags:** Never invent or synthesize historical flags to force expected distressed-company hits (`seed://`, `SYNTH_*`, `Test Corp`, `/api/event-studies/sandbox-demo` prohibited; synthetic fixtures allowed strictly inside isolated unit tests).
11. **Timestamp Integrity:** Never use naive `datetime` objects; use IANA timezones (`America/New_York`, `Asia/Kolkata`); preserve `source_published_at`, `source_timezone`, and `published_at_utc`; never substitute `reporting_period_end` or retrieval time for filing availability.
12. **Form 4 Availability Rule:** Preserve insider Form 4 transaction dates separately and never substitute transaction dates for SEC public filing availability (`acceptanceDateTime` / `published_at_utc`).

## Macro Exposure Matrix Guardrails (Rules 13–18)

13. **Historical Validity Intervals:** Every macro relationship in `entity_macro_exposure` must carry dated `[valid_from, valid_to)` validity anchored to verified source disclosures.
14. **Point-in-Time Rolling Statistics:** Compute every rolling correlation, beta, and statistical test strictly as of its `as_of_utc` timestamp using only entity and macro observations available at or before `as_of_utc`.
15. **No Future Macro Leakage:** Never permit future macro observations or late-published releases to enter earlier correlations, betas, or UI as-of cutoffs.
16. **Preserve Economic Revisions:** Separate `observation_date` from `source_published_at_utc` in `macro_factor_observations` and preserve original vintages/revisions.
17. **Correlation vs Causation:** Never present rolling statistical correlations or betas as causal proof.
18. **Calculation Provenance:** Always persist sample observation counts (`sample_size`), `calculation_version`, window length, p-values, and hypothesis status (`CONFIRMED`, `REFUTED`, `INSUFFICIENT_DATA`, `UNSTABLE`, `PENDING`).

## Walk-Forward Validation Guardrails (Rules 19–25)

19. **Chronological Walk-Forward Splits:** Enforce strictly ordered expanding walk-forward folds anchored to exchange trading-session boundaries.
20. **Purge Overlapping Label Windows:** Remove any training event whose label evaluation window overlaps the protected test window (`label_available_at_utc < test_start_utc`).
21. **Configured Embargo:** Apply the configured trading-session embargo (`embargo_sessions`) between evaluation windows to block serial-correlation leakage.
22. **Training-Only Preprocessing:** Fit standardization, imputation, feature selection, and regularization hyperparameters exclusively inside each fold's training split.
23. **Leakage Rejection:** Reject any observation or feature with `feature_available_at_utc > prediction_as_of_utc`, immature labels, or future amended filing leakage.
24. **Naive Baseline Comparisons:** Compare every candidate feature group against naive baselines (`MODEL_0` zero-return, `MODEL_1` historical mean, `MODEL_2` market-only).
25. **Genuine Out-of-Sample Evidence:** Never claim predictive lift or guarantee investment returns without verified out-of-sample metrics and uncertainty estimates.

## Engineering Discipline (Rules 26–32)

26. **Test Migrations Against MariaDB:** Run `alembic upgrade head` and schema tests directly against MariaDB (never substitute SQLite for MariaDB temporal checks).
27. **Idempotent Ingestion & Persistence:** Enforce deterministic identifiers, `UNIQUE` keys, checkpoints, and transactional upserts so reruns never duplicate records.
28. **No Silent Data Loss:** Flag missing bars (`session_close_utc <= retrieved_at` only), delistings, suspensions, and incomplete event windows using explicit statuses and `None` / `N/A`; never silently drop events or coerce missing returns to zero.
29. **Preserve Unrelated Changes:** Respect concurrent work, shared contracts (`contracts.py`, `retry.py`, `db/models.py`, `db/repositories.py`), and Alembic revision order; never overwrite unrelated user modifications.
30. **Inspect Diff Before Completion:** Review `git diff` (`/diff`) before marking any milestone complete.
31. **Regression Tests After Interface Changes:** Run `ruff`, `mypy`, and `pytest` across affected unit and MariaDB integration suites after modifying shared models, services, or APIs; use Conventional Commits (`feat`, `fix`, `refactor`, `chore`).
32. **Preserve Phase 1 Functionality:** Keep Phase 1 Event Study mathematics (`CAR` = `SUM(AR_i,t)`, `BHAR` = `PROD(1+R_i,t) - PROD(1+R_b,t)`, never interchangeable), exchange calendars, and `/api/event-studies/*` + `/api/universe` endpoints intact.

## Completion Honesty (Rules 33–35)

33. **Distinguish Readiness States:** Clearly separate **Implemented & Verified**, **Implemented & Unverified**, **Blocked by External Dependencies**, and **Not Implemented**.
34. **No Fabricated Test Evidence:** Never report passing tests, migrations, DB records, or live UI verification without observed tool outputs run after the final edit.
35. **Evidence-Based Release Reports:** Deliver structured release reports recording executed commands, migration inventory, test counts, UI checks, limitations, and unresolved blockers.
