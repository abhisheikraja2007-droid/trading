# Phase 2 Workstation UI & API Integration Report

## 1. Executive Summary

Upgraded the MariaDB-backed FastAPI dashboard ([dashboard.html](file:///home/abhisheik/Projects/Trading/src/pit_research/api/dashboard.html)), Phase 2 API serializers ([phase2_service.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/phase2_service.py)), and FastAPI route handlers ([app.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/app.py)) into a unified, responsive, 4-view **Phase 2 Financial Forensic and Macro Intelligence Workstation** alongside the preserved **Phase 1 Event Study Engine** view.

All charts, metrics, evidence panels, correlation heatmaps, walk-forward tables, and entity profiles render directly from live **MariaDB** queries (`source = "mariadb"`), with zero mock data in production mode, strict `N/A` preservation for missing values (never coerced to zero), and mandatory governance/statistical disclaimers displayed inline.

---

## 2. Implemented API Endpoints

- `GET /api/phase2/overview` — Live database health, forensic flag totals, macro interval totals, and Step 3 leakage-audit summary.
- `GET /api/phase2/forensics` — Paginated forensic flags with `market`, `category`, `severity`, `detection_status`, `entity_id`, `flag_type`, and `search` filters, `summary.by_market` (`US` vs `IN` severity breakdown), and `summary.signal_buckets` across all 7 governance/disclosure categories.
- `GET /api/phase2/forensics/{flag_id}` — Full immutable evidence detail payload (`historical_ticker`, `exchange`, `rule_id`, `rule_version`, `metric_value`, `threshold_value`, `published_at_utc`, `source_timezone`, `next_exec_session_open_utc`, `source_provider`, `source_record_id`, `source_ref`, `source_url`, `evidence_json`, and non-legal-finding disclaimer). Returns HTTP `404` for unknown UUIDs.
- `GET /api/phase2/macro` — Point-in-Time macro exposure matrix (`correlation_matrix`), `available_as_of_dates`, `entities`, `factors`, `hypotheses`, `history`, and rolling statistics strictly filtered to `as_of_utc <= cutoff` and `[valid_from, valid_to)` when `as_of` is supplied.
- `GET /api/phase2/predictive` — Returns persisted Step 3 purged expanding walk-forward runs (`MODEL_0`–`MODEL_5`, `LOGIT_BINARY`) with aggregate metrics, baseline comparisons, feature registry metadata, leakage-audit verdicts, and chronological fold breakdowns.
- `GET /api/phase2/entities` and `GET /api/phase2/entities/{entity_id}` — Consolidated entity directory and full Entity Research Profile combining immutable entity identity, `[valid_from, valid_to)` identifier intervals, corporate actions, historical filings, forensic flags, macro hypotheses/rolling history, T+5 event-study metrics, and OOS predictive coverage. Returns HTTP `404` for unknown UUIDs.

---

## 3. Workstation Views & Live Verification

Live browser verification ran via Playwright Chromium against `uv run --no-sync pit serve` (`http://127.0.0.1:8000/`) connected to MariaDB:

| Check | Result | Observed Evidence |
| --- | --- | --- |
| Console Errors / Warnings | Passed | `0` console errors, `0` warnings across all 5 tabs |
| Network HTTP Responses | Passed | All `/health` and `/api/*` requests returned `200 OK` |
| Header Status Badges | Passed | `MariaDB: Connected (UTC)`, `PiT Integrity: 2369 flags / 23405 macro intervals`, `Audit: Leakage PASS` |
| **View 1 — Forensic Intelligence** | Passed | KPIs: `2369` total, `138` Critical, `230` High, `2054` US, `315` India; buckets (`Auditor Resignation: 26`, `Form 4 Cluster Selling: 1779`, `RPT Anomalies: 15`, `Promoter Pledge: 9`, `SEBI Enforcement: 2`, `Accounting Restatement: 0`, `SBC Dilution: 0`); US vs IN SVG chart + clickable timeline SVG + Evidence side panel (`FRC` HTTP 404 XBRL trace keeping `N/A` metrics) |
| **View 2 — Macro Exposure Matrix** | Passed | Latest view: `241 rows`, `72` entity selector options, `19` factor options, `33` interactive matrix cells, `118` history/hypothesis rows; switching cutoff to `2026-12-28 21:00:00 UTC` updated `#mCutoffBadge` (`As-Of: 2026-12-28 21:00:00 UTC`) and displayed `924 rows` bounded `as_of_utc <= cutoff` |
| **View 3 — Walk-Forward Validation** | Passed | `10 persisted runs` (`MODEL_0..5` + `LOGIT_BINARY`), `Purge & Embargo Audit: ALL PASSED`; `MODEL_5 RIDGE` (`16191 (5 folds)`): Rank IC `0.0172`, Hit Rate `50.9%`, Mean T+5 CAR `+0.02%`, Spread `+0.135%`, Clustered t-stat `0.76`, OOS R² `-0.0748`, 95% CI `[-0.13%, 0.17%]`; SVG fold IC and CAR spread charts rendered |
| **View 4 — Entity Research Profile** | Passed | `71` listed entities; inspected delisted (`BBBY — 20230930-DK-Butterfly-1, Inc.`, `42` flags, `120` macro rows, `MEAN T+5 MARKET CAR: N/A`) and active (`GOOGL — Alphabet Inc.`, `1` identifier, `80` filings, `121` flags, `121` macro rows, `40` T+5 event rows shown, `100` complete T+5 events, Mean T+5 CAR `-1.04%`) |
| **Phase 1 — Event Study Engine** | Passed | Preserved all 22 required DOM IDs, rendered `18554 events` with `25` paginated rows and inline SVG charts (`#distChart`, `#comparisonChart`, `#timelineChart`) |
| Mobile Responsiveness (`390x844`) | Passed | `scrollWidth=375 <= innerWidth=390` (`overflowPx: -15`), zero horizontal overflow |

---

## 4. Analytical Caveats & Data Limitations

1. **Governance Indicators vs Legal Findings:** Forensic flags are deterministic disclosure-rule alerts and explicitly state they are not confirmed legal or accounting findings.
2. **Correlation vs Causation:** Macro rolling correlations (`60d`, `252d`) and regression betas capture historical co-movement up to the selected `As-Of` timestamp and do not establish causal direction.
3. **Out-of-Sample Non-Guarantee:** Walk-forward results measure historical purged out-of-sample performance on completed T+5 windows and are not guaranteed investment predictions. Missing metrics (`auroc`, incomplete CAR windows, or categorical disclosures) remain rendered as `N/A` and are never coerced to zero.

---

## 5. Automated Test & Static Check Verification

Re-run executed after the final code edit to verify clean linters, strict types, and live MariaDB UI/API suites:

- `uv run --no-sync ruff check src tests migrations scripts && uv run --no-sync mypy src`
- `uv run --no-sync pytest tests/unit/test_api.py tests/integration/test_phase2_workstation_ui_api.py tests/integration/test_phase2_pit_integration.py tests/ingestion/test_phase2_pit_verifier.py -v`
