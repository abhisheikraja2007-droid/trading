# Phase 2 Step 1: Deterministic Forensic Red-Flag Engine Validation Report

- **Generated At (UTC):** `2026-12-30T17:14:00+00:00`
- **Database Engine:** MariaDB `13.1.2-MariaDB` (`CachyOS`, InnoDB, `utf8mb4_unicode_ci`, Alembic revision `0008_step1_forensics (head)`)
- **Validation Verdict:** **STEP 1 IMPLEMENTED & VERIFIED** across schema/migrations (`0008_step1_forensics`), configurable rule registry (`forensic_rule_versions`), US & India detectors (`src/forensics/*`), live MariaDB execution (`61` `step1_v1.0.0` flags alongside `2,308` Phase 2 rows), idempotent reruns (`0` duplicates), independent future-leakage/boundary PiT audit (`22/22` pytest passed), `ruff` clean, and strict `mypy` (`63` source files) clean.

---

## 1. Deliverable Inventory

| Component | Path | Status |
| :--- | :--- | :--- |
| Source Mapping & Design Plan | [PHASE_2_STEP1_FORENSIC_SOURCE_MAPPING.md](file:///home/abhisheik/Projects/Trading/docs/PHASE_2_STEP1_FORENSIC_SOURCE_MAPPING.md) | Verified |
| Migration `0008_step1_forensics` | [0008_step1_forensic_schema.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0008_step1_forensic_schema.py) | Verified (`pit_research_test` round-trip + `pit_research` head) |
| Frozen Contracts & Service Models | [models.py](file:///home/abhisheik/Projects/Trading/src/forensics/models.py) | Verified (`ruff` + `mypy --strict`) |
| Immutable Evidence & Lineage | [evidence.py](file:///home/abhisheik/Projects/Trading/src/forensics/evidence.py) | Verified (`RawPayloadStore` paths only; zero blob duplication) |
| Auditable Rule Configuration Registry | [rule_engine.py](file:///home/abhisheik/Projects/Trading/src/forensics/rule_engine.py) | Verified (`9` rules synced to `forensic_rule_versions`) |
| US Deterministic Detectors | [us_detectors.py](file:///home/abhisheik/Projects/Trading/src/forensics/us_detectors.py) | Verified (`8-K 4.01`, `8-K 4.02`, Form 4 XML `14d` `S` cluster, XBRL `SBC/OCF` & dilution) |
| India Deterministic Detectors | [india_detectors.py](file:///home/abhisheik/Projects/Trading/src/forensics/india_detectors.py) | Verified (Auditor resignation, RPT, Standalone vs Consolidated, Promoter Pledge SHP/SAST, SEBI Orders) |
| Unified Orchestration Service | [forensic_service.py](file:///home/abhisheik/Projects/Trading/src/forensics/forensic_service.py) | Verified (`ForensicService` + CLI `uv run pit run-step1-forensics`) |
| Step 1 Test Suite (`22` tests) | [tests/forensics/](file:///home/abhisheik/Projects/Trading/tests/forensics/) | **22/22 passed in `60.69s`** (`ruff` + `mypy src` 0 issues) |

---

## 2. MariaDB `0008_step1_forensics` Schema & Integrity Checks

- **Upgraded `forensic_flags` Columns:** Added and backfilled `flag_type`, `severity_score`, `severity_level`, `metric_value` (nullable for categorical disclosures), `threshold_value` (nullable), `metric_unit`, `filed_at_utc`, `source_ref`, `evidence` (JSON), `detector_version`, `first_detected_at`, `last_verified_at`, and `flag_status`.
- **Database Constraints & Indexes:** Enforces `ck_ff_flag_status`, `ck_ff_no_lookahead_filed` (`next_exec_session_open_utc >= filed_at_utc`), `ix_ff_entity_time (entity_id, next_exec_session_open_utc)`, `ix_ff_market_type (market, flag_type)`, and `uq_ff_source_step1 (entity_id, flag_type, rule_version, source_provider, source_record_id)`.
- **Live DB Audit After Double-Execution (`pit_research`):**
  - Before rerun: `61` `step1_v1.0.0` flags (`36` India, `25` US).
  - After idempotent India rerun (`task-1794`): `61` rows total (`0` duplicates created), `36` India rows updated `last_verified_at > first_detected_at` while preserving `first_detected_at`.
  - Integrity counters: `BAD_PIT: 0` (`0` rows with `next_exec_session_open_utc < filed_at_utc`), `BAD_SHA: 0`, `ORPHAN_FILINGS: 0`.

---

## 3. Live Corpus Persistence & Sample Detections (`pit_research`)

### India Market (`--market IN --include-live-feeds`)
- **Evaluated:** `24` entities; `36` rows persisted (`0` diagnostics):
  - `IN_AUDITOR_RESIGNATION`: `13` (`1` `ACTIVE` `CRITICAL` — Maruti Suzuki statutory auditor disclosure `MARUTI:106228274`, filed `2025-05-12T11:49:36Z` -> `2025-05-13T03:45:00Z`; `12` routine secretarial/statutory auditor notices marked `INDETERMINATE` `LOW` instead of false-flagging adverse resignation).
  - `IN_RPT_EXPOSURE`: `15` `INDETERMINATE` (`LOW`, threshold `0.10`, e.g., Kotak Mahindra Bank `KOTAKBANK:106219233`, HDFC Bank `500180:...`, preserving official PDF attachment references because machine-readable RPT numeric tables are not exposed via NSE JSON).
  - `IN_STANDALONE_CONSOLIDATED_DIVERGENCE`: `8` `INDETERMINATE` (`LOW`, e.g., `ICICIBANK:164:CONSOLIDATED:MISSING_STANDALONE`, `YESBANK:127:CONSOLIDATED:MISSING_STANDALONE` when matching Standalone quarters were absent on live NSE feeds).

### US Market (`--market US --fetch-documents --fetch-xbrl`)
- **Evaluated:** `24` entities across persisted Form 4 / 8-K / CompanyFacts feeds; `25` rows persisted (`0` diagnostics):
  - `US_FORM4_CLUSTER_SELL`: `25` `ACTIVE` (`24 HIGH`, `1 CRITICAL`) after stripping `xsl*/`, parsing raw SEC XML, filtering strictly `transactionCode == 'S'` with positive shares & verified insider roles, excluding `aff10b5One == '1'`, `F`, `M`, `G`, and superseded `4/A` filings, and anchoring strictly on `max(filed_at_utc)`:
    - Peak cluster: `PROCTER & GAMBLE Co` — `7.0` distinct selling insiders vs threshold `3.0` (`2026-10-30`..`2026-11-12`), filed `2026-11-12T22:11:07Z` -> `2026-11-13T14:30:00Z` (EST `09:30`), `CRITICAL` (`100.0`).
    - EDT vs EST transition verified live: `2026-10-26T19:37:25Z` -> `2026-10-27T13:30:00Z` vs `2026-11-12T22:11:07Z` -> `2026-11-13T14:30:00Z`.

---

## 4. Genuine Historical Distressed Entity Validation (`test_distressed_entities.py`)

Verified against live SEC EDGAR, NSE India, SEBI feeds, read-only `pit_research`, and isolated `pit_research_test`:

| Entity | Historical Identifier Resolution | Observed Live Verification Result |
| :--- | :--- | :--- |
| **Silicon Valley Bank (`SIVB`)** | CIK `0000719739` (`DELISTED`) | Live SEC EDGAR `submissions` + `companyfacts` triggered `US_SBC_DILUTION` `ACTIVE` (`YoY_diluted_growth=0.050814`, filed `2023-02-24T21:43:08Z`, mapped `2023-02-27T14:30:00Z`) and detected `31` historical `US_FORM4_CLUSTER_SELL` windows (`2018`–`2023`). |
| **First Republic Bank (`FRC`)** | CIK `0001132979` (`ACQUIRED`) | Live SEC EDGAR returned `43` `SC 13G`/`40-6B/A` filings (zero `8-K`/`10-K`/Form 4) and `CompanyFacts HTTP 404` (FDIC-regulated); emitted `US_SBC_DILUTION` `INDETERMINATE` with `metric_value=None` (zero fabricated ratios). |
| **DHFL (`Piramal Finance`)** | Resolved historical ticker `DHFL` as of `2019-06-01` (`[valid_from, valid_to)`) | Live NSE returned `65` historical financial quarters and `23` SHP quarters (`39.21%` promoter holding through `2021-06-30`); zero fabricated flags emitted. |
| **Yes Bank (`YESBANK`)** | `RECONSTRUCTED` (not misclassified as delisted) | RPT PDF filings honestly marked `INDETERMINATE`; live NSE returned `95` financial quarters (`2022-06-30` `MISSING_STANDALONE` -> `INDETERMINATE`) and `23` live SEBI orders checked; Supreme Court AT-1 / KMP routine notices not false-flagged. |
| **Bed Bath & Beyond (`BBBY`)** | CIK `0000886158` (`DELISTED`) | SEC smoke test cleanly `CLEARED` non-restatement `10-Q/A` & `10-K/A` amendments (`2019`/`2021`) and triggered `US_SBC_DILUTION` (`2022`/`2023`, `SBC/OCF=1.9638`, `NEGATIVE_OCF`). |

---

## 5. Independent Verifier & Quality Gate Checks

- **`tests/forensics/` (`22/22 passed in 60.69s` after all fixes):**
  - `test_distressed_entities.py` (`2/2`), `test_india_detectors.py` (`6/6`), `test_pit_verifier.py` (`5/5` covering all 10 required properties + future-leakage trap + holiday/after-hours/exact-open/+1s boundaries), `test_schema_and_rules.py` (`3/3`), `test_us_detectors.py` (`6/6`).
- **Static Analysis:** `uv run ruff check src tests migrations scripts` (`All checks passed!`), `uv run mypy src` (`Success: no issues found in 63 source files`).
- **Verifier Audit Fixes Applied & Re-Verified:** Fixed `parse_nse_shp_xbrl` alternate BSE/NSE context IDs & `PledgedOrEncumberedNumberOfShares` tag, `corporate-pledgedata` `compBroadcastDate` priority, `RECONSTRUCTED` equity inclusion in `run_india_step1_detection`, and weekend/after-hours next-session fallback in `_safe_map_exec_open`.

---

## 6. Known Honest Limitations & Unverified Items

1. **RPT PDF-Only Disclosures:** Per [PHASE_2_STEP1_FORENSIC_SOURCE_MAPPING.md](file:///home/abhisheik/Projects/Trading/docs/PHASE_2_STEP1_FORENSIC_SOURCE_MAPPING.md), NSE JSON RPT endpoints return `404` and NSE/BSE RPT disclosures carry PDF attachments rather than numeric XBRL APIs; Step 1 preserves source links and marks unparsed RPT filings `INDETERMINATE` rather than fabricating numeric ratios.
2. **2-Year DB Filing Window:** Live `--market US` persistence operated on the `2024-12-30`..`2026-12-30` `filings` DB window (plus multi-year SEC archive tests on distressed entities in `test_distressed_entities.py`). Full multi-year US Form 4 ingestion across all `24` companies back to `2018` can be enabled anytime via `--include-live-feeds`.
