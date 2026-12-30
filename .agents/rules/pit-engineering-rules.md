---
description: Permanent workspace engineering rules (Rules 1-35) covering MariaDB architecture, forensics, macro exposure, walk-forward validation, engineering discipline, and completion honesty.
trigger: always_on
---

# Permanent Engineering Rules — PiT Financial Research Platform

## DATABASE (Rules 1–6)
1. **MariaDB Only:** MariaDB (`mysql+pymysql://`) is the sole approved relational database engine; enforce `DATETIME(6)` in UTC (`SET time_zone = '+00:00'`), `STRICT_ALL_TABLES`, and isolate destructive tests cleanly to `TEST_DATABASE_URL` (`pit_research_test`).
2. **No PostgreSQL / TimescaleDB SQL:** Never generate PostgreSQL or TimescaleDB-specific SQL, `TIMESTAMPTZ`, `btree_gist`, `EXCLUDE USING GIST`, or PostgreSQL range syntax.
3. **Version-Verified Temporal Features:** Inspect and verify the installed MariaDB server version before applying advanced temporal syntax or DDL features.
4. **Application-Time Periods:** Use MariaDB Application-Time Periods (`PERIOD FOR ... (valid_from, valid_to)`) and `WITHOUT OVERLAPS` unique constraints where supported by the verified MariaDB version.
5. **Approved Open-Ended Sentinel:** Represent open-ended temporal validity bounds consistently using the approved UTC sentinel `9999-12-31 23:59:59.999999` (or `NULL` strictly where Phase 1 schemas already mandate it).
6. **Preserve Phase 1 Contracts:** Preserve existing Phase 1 Alembic migrations, foreign keys, temporal triggers, and schema contracts.

## FORENSICS (Rules 7–12)
7. **Source Evidence Traceability:** Every forensic flag must retain immutable source evidence (`source_provider`, `source_record_id`, `raw_payload_reference` / `payload_sha256`, `published_at_utc`, `next_exec_session_open_utc`).
8. **Deterministic & Versioned Detectors:** Every forensic detector must execute deterministically and persist explicit `detector_version` and `rule_version` metadata.
9. **Indicators, Not Legal Proof:** Present and treat every forensic flag strictly as a deterministic disclosure/risk indicator — never as proof of fraud, illegality, or misconduct.
10. **No Fabricated Historical Flags:** Never manufacture or back-fill synthetic forensic flags to force distressed-company detection; report unavailable filings explicitly.
11. **Timestamp Preservation:** Preserve original filing and public availability timestamps alongside normalized UTC timestamps; never substitute `reporting_period_end` or retrieval time for `published_at_utc`.
12. **Form 4 Filing Availability:** Never substitute insider Form 4 transaction dates for Form 4 public filing/SEC acceptance availability timestamps.

## MACRO (Rules 13–18)
13. **Dated Historical Validity:** Every macro exposure relationship must carry explicit `[valid_from, valid_to)` historical validity bounds tied to dated disclosures.
14. **Point-in-Time Rolling Statistics:** Calculate every rolling correlation, beta, and test statistic strictly as of its `as_of_utc` cutoff using only data published at or before that timestamp.
15. **Zero Future Macro Observations:** Never allow future macro observations or late-published releases into earlier factor calculations or backtests.
16. **Preserve Economic Revisions:** Separate `observation_date` from `source_published_at_utc` and retain historical data vintages/revisions rather than overwriting earlier vintages without provenance.
17. **Correlation Is Not Causation:** Clearly distinguish statistical co-movement and rolling regression betas from causal claims across APIs, reports, and UI views.
18. **Version & Sample Metadata:** Persist exact observation sample counts, calculation versions, window parameters, and p-values/status alongside every empirical macro metric.

## VALIDATION (Rules 19–25)
19. **Chronological Walk-Forward:** Evaluate predictive models strictly with chronologically ordered expanding walk-forward folds using trading-session boundaries.
20. **Purge Overlapping Labels:** Purge any training observation whose label evaluation window overlaps the protected test window (`label_available_at_utc < test_start_utc`).
21. **Configured Embargo:** Apply the configured session embargo between adjacent evaluation blocks before subsequent training windows.
22. **Training-Only Preprocessing:** Fit scaling, missing-value imputation, feature selection, and regularization hyperparameters strictly inside each training fold — never on full-sample statistics.
23. **Leakage Rejection:** Explicitly test for and reject future features (`feature_available_at_utc > prediction_as_of_utc`), immature labels, amended restatement leakage, and future scaler contamination.
24. **Naive Baseline Benchmarks:** Always evaluate and report models alongside naive baselines (`MODEL_0` zero-return, `MODEL_1` historical training mean, `MODEL_2` market-only).
25. **Verified Out-of-Sample Evidence:** Never claim predictive improvement or present model scores as investment guarantees without verified out-of-sample metrics and uncertainty estimates.

## ENGINEERING (Rules 26–32)
26. **MariaDB Migration Verification:** Execute and verify every Alembic migration against an actual MariaDB instance (never substitute SQLite for MariaDB temporal checks).
27. **Idempotent Pipelines:** Enforce deterministic IDs, database `UNIQUE` constraints, and transactional upserts so repeated ingestion or analytics runs never duplicate records.
28. **No Silent Data Loss:** Explicitly flag missing prices, delistings, suspensions, HTTP failures, incomplete windows, and missing values (`None` / `N/A`) — never silently drop rows or coerce missing values to zero.
29. **Preserve Unrelated Changes:** Respect concurrent workspace state and never overwrite unrelated user edits, configs, or environment files.
30. **Diff Inspection Before Completion:** Inspect `git diff` (`/diff`) before declaring any implementation stage complete.
31. **Post-Interface Regression Tests:** Re-run full unit, temporal-integrity, `ruff`, `mypy`, and MariaDB integration tests after any shared schema, service, or API interface edit.
32. **Preserve Phase 1 Functionality:** Maintain full backwards compatibility with Phase 1 exchange calendars (`America/New_York`, `Asia/Kolkata`), entity UUIDs, event-study `CAR`/`BHAR` separation, and existing UI/API contracts.

## COMPLETION (Rules 33–35)
33. **Honest Status Classification:** Explicitly distinguish **Implemented & Verified**, **Implemented & Unverified**, **Blocked by External Dependencies**, and **Not Implemented**.
34. **Zero Fabricated Results:** Never claim passing tests, migrations, DB coverage, or UI checks without observed execution output run after the final edit.
35. **Evidence-Based Release Reports:** Produce reproducible release reports containing actual commands, schema/migration inventories, test counts, UI verification findings, and known limitations.
