# Phase 2 Step 2 — MariaDB Temporal Macro Exposure & Empirical Validation Report

**Verification Timestamp:** `2026-12-30T17:53:29Z`
**Database Engine:** `MariaDB` (`mysql+pymysql://`, UTC `DATETIME(6)`, `Application-Time Periods` with `WITHOUT OVERLAPS` and sentinel `9999-12-31 23:59:59.999999`)
**Calculation Version:** `step2_rolling_v1.0.0` | **Hypothesis Rule Version:** `step2_hyp_v1.0.0` | **Ingestion Version:** `step2_macro_v1.0.0`

---

## 1. Executive Summary

Phase 2 Step 2 (`PILLAR A` through `PILLAR H`) has been implemented, migrated onto MariaDB (`0009_step2_macro`), populated from live internet providers without fabricated data or synthetic fallbacks, verified against independent future-observation and vintage leakage traps, and exposed via CLI and FastAPI endpoints:

- **Live Macro Factor Registry & Vintage Observations:** All `18` configured macro factor definitions in `macro_factors` (and synchronized into `macro_factor_series`) were registered, and `16` external time-series feeds (FRED/ALFRED CSVs, US Treasury Daily Yield Curve CSV, and Yahoo Finance futures/FX/index feeds) ingested `7,186` live observations across `2024-12-30` to `2026-12-30` with `0` provider errors, including multi-revision ALFRED `US_CPI_INDEX` (`CPIAUCSL`) vintage history (`revision_number = 2` captured on `2025-01-01` published `2026-02-20T18:30:00Z`).
- **MariaDB Application-Time Exposure Matrix:** `entity_macro_exposure` enforces `PERIOD FOR exposure_period (valid_from, valid_to)` and `UNIQUE (entity_id, factor_code, exposure_period WITHOUT OVERLAPS)`, backed by `118` disclosure-anchored hypotheses across `48` sandbox entities — including `3` SEC `10-K` `FilingSummary.xml` + XBRL `R*.htm` geographic revenue share extractions with exact reported units and normalization methods (`PEPSICO INC`: `31.0000%`, `AMERICAN TOWER CORP /MA/`: `52.4989%`, `JOHNSON & JOHNSON`: `57.0658%`), while leaving `revenue_share_pct = NULL` when qualitative or PDF-only disclosures lack machine-readable percentages.
- **Empirical Rolling Statistical Validation:** `RollingExposureEngine` evaluated all `48` entities on `252`-session and `60`-session aligned return windows (`step2_rolling_v1.0.0`), producing `241` active factor-entity evaluation intervals (`70` `CONFIRMED`, `76` `PENDING`, `24` `UNSTABLE`, `3` `REFUTED`, `68` `INSUFFICIENT_DATA`) using Newey-West HAC standard errors, Ljung-Box autocorrelation checks, Breusch-Pagan heteroskedasticity checks, MAD outlier trimming sign-consistency checks, half-sample structural break tests, and Benjamini-Hochberg FDR multiple-testing adjustment.
- **Verification & Isolation:** `ruff check src tests migrations scripts` and `mypy --strict src` pass with zero errors (`69` source files), and the macro/Phase 2 test suite (`24` tests covering all `15` Pillar G requirements including MariaDB overlap rejection and independent future-observation leakage traps against `pit_research_test`) passes `24/24`.

---

## 2. Architecture & Schema Inventory

| Component | Artifact / Table | Key Temporal & Integrity Controls |
| --- | --- | --- |
| Migration `0009` | [0009_step2_macro_matrix.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0009_step2_macro_matrix.py) | Renames 0007 numeric table to `macro_rolling_exposures`; creates `macro_factors`, `entity_macro_exposure` (`PERIOD FOR exposure_period (valid_from, valid_to)` + `WITHOUT OVERLAPS`), and vintage columns on `macro_factor_observations`. |
| Factor Registry | [factor_registry.py](file:///home/abhisheik/Projects/Trading/src/macro/factor_registry.py) | Defines `18` `MacroFactorSpec` items across `COMMODITY`, `CURRENCY`, `INTEREST_RATE`, `MARKET_INDEX`, `POLICY`, `REVENUE_GEOGRAPHY`; deterministic `uuid5` IDs; idempotent MariaDB upserts. |
| Vintage Ingestion | [factor_ingestion.py](file:///home/abhisheik/Projects/Trading/src/macro/factor_ingestion.py) | `FredVintageIngestionAdapter`, `UsTreasuryYieldIngestionAdapter`, `YahooMacroIngestionAdapter`; SHA-256 `RawPayloadStore` lineage; `select_latest_vintages` & `query_observations_as_of`. |
| Temporal Hypotheses | [exposure_service.py](file:///home/abhisheik/Projects/Trading/src/macro/exposure_service.py) | Live SEC `10-K`/`20-F` `FilingSummary.xml` & HTML parser; filing keyword hypothesis matcher; `upsert_exposure_hypothesis` with automatic contiguous interval closing & upper-bound clamping. |
| Statistical Policy | [statistics.py](file:///home/abhisheik/Projects/Trading/src/macro/statistics.py) | `ValidationPolicy` (`min_observations=60`, `alpha=0.05`, `fdr_alpha=0.10`, `hac_maxlags=4`, `outlier_sigma=5.0`, `max_subsample_beta_ratio=5.0`); `CONFIRMED` / `REFUTED` / `UNSTABLE` / `INSUFFICIENT_DATA` / `PENDING`. |
| Rolling Engine | [rolling_exposure.py](file:///home/abhisheik/Projects/Trading/src/macro/rolling_exposure.py) | As-of identifier resolution (`[valid_from, valid_to)`), calendar-aligned equity returns, 60d/252d rolling OLS + correlation + HAC, SHA-256 `input_window_hash`, idempotent `persist_evaluations`. |
| CLI & API | [cli.py](file:///home/abhisheik/Projects/Trading/src/pit_research/cli.py), [phase2_service.py](file:///home/abhisheik/Projects/Trading/src/pit_research/api/phase2_service.py) | Commands `sync-step2-factors`, `sync-step2-hypotheses`, `run-step2-macro`; `/api/phase2/overview` & `/api/phase2/macro` serve MariaDB hypotheses and rolling results. |

---

## 3. Live Source & Observation Provenance

Executed via `uv run --no-sync pit run-step2-macro --alfred-vintages 2025-02-15,2026-02-20,2026-12-30 --max-sec-entities 24`:

| Source Provider | Factors Covered | Persisted Rows | Max `revision_number` | Ingestion Issues |
| --- | --- | ---: | ---: | --- |
| `yfinance` | `BRENT_CRUDE` (`BZ=F`), `COPPER_HG` (`HG=F`), `USD_INR` (`USDINR=X`), `DXY_INDEX` (`DX-Y.NYB`), `US_3M_TBILL` (`^IRX`), `SP500_INDEX` (`^GSPC`), `NIFTY50_INDEX` (`^NSEI`), `US_VIX` (`^VIX`), `INDIA_VIX` (`^INDIAVIX`) | 5,026 | 1 | None |
| `fred_public_csv` | `BRENT_CRUDE_FRED` (`DCOILBRENTEU`), `US_10Y_YIELD` (`DGS10`), `US_HY_SPREAD` (`BAMLH0A0HYM2`), `US_FED_FUNDS` (`FEDFUNDS`), `INDIA_POLICY_RATE` (`IRSTCI01INM156N`), `INDIA_CPI_INDEX` (`INDCPIALLMINMEI`) | 1,637 | 1 | None |
| `us_treasury` | `US_10Y_YIELD` (Daily Treasury Par Yield Curve CSV cross-verification) | 499 | 1 | None |
| `fred_alfred` | `US_CPI_INDEX` (`CPIAUCSL` across `2025-02-15`, `2026-02-20`, `2026-12-30` vintages) | 24 | 2 | None |
| **Total** | **16 time-series feeds (18 catalog entries including disclosure-driven policies/geo)** | **7,186** | **2** | **0 errors** |

Observed ALFRED revision example persisted in `macro_factor_observations`:
- `US_CPI_INDEX` (`observation_date = 2025-01-01`): captured `revision_number = 2`, `observation_value = 318.96100000`, `source_published_at_utc = 2026-02-20 18:30:00`, stored distinctly from `revision_number = 1` via `uq_macro_obs_vintage (factor_id, observation_date, revision_number, source_provider)`.

---

## 4. Temporal Hypothesis Matrix (`entity_macro_exposure`)

`118` disclosure-anchored rows persisted cleanly with zero overlapping `(entity_id, factor_code)` intervals:

| `factor_code` | `exposure_category` | Hypothesis Rows | Non-Null `revenue_share_pct` |
| --- | --- | ---: | ---: |
| `BRENT_CRUDE` | `COST` | 38 | 0 |
| `BRENT_CRUDE` | `REVENUE` | 26 | 0 |
| `NIFTY50_INDEX` | `MARKET_BETA` | 22 | 0 |
| `SP500_INDEX` | `MARKET_BETA` | 20 | 0 |
| `US_PHARMA_TARIFF_POLICY` | `POLICY` | 4 | 0 |
| `USD_INR` | `COST` | 3 | 0 |
| `US_REVENUE_GEO_SHARE` | `GEOGRAPHY` | 3 | 3 |
| `COPPER_HG` | `COST` | 2 | 0 |

### Extracted SEC `10-K` Geographic Revenue Disclosures

| Entity | Factor | US Revenue % | Currency | Reported Period | Normalization Method | `valid_from` (UTC) | `valid_to` (UTC) |
| --- | --- | ---: | --- | --- | --- | --- | --- |
| `AMERICAN TOWER CORP /MA/` | `US_REVENUE_GEO_SHARE` | 52.4989% | `USD` | `Dec. 31, 2025` | `MILLIONS_TO_RATIO_PCT` | `2026-02-24 21:09:23` | `9999-12-31 23:59:59.999999` |
| `JOHNSON & JOHNSON` | `US_REVENUE_GEO_SHARE` | 57.0658% | `USD` | `Dec. 28, 2025` | `MILLIONS_TO_RATIO_PCT` | `2026-02-11 21:07:11` | `9999-12-31 23:59:59.999999` |
| `PEPSICO INC` | `US_REVENUE_GEO_SHARE` | 31.0000% | `USD` | `Dec. 27, 2025` | `DIRECT_DISCLOSED_PCT` | `2026-02-02 23:08:04` | `9999-12-31 23:59:59.999999` |

Entities without machine-readable geographic revenue breakdowns (e.g., Indian PDF-only announcements or filings whose `R*.htm` note omitted country-level dollar/percentage tables) retain `revenue_share_pct = NULL` rather than inferred HQ/sector approximations.

---

## 5. Empirical Rolling Validation Summary (`step2_rolling_v1.0.0`)

Active `9999-12-31 23:59:59.999999` intervals (`241` evaluations across `48` entities):

| Classification | Active Count | Policy Trigger |
| --- | ---: | --- |
| `CONFIRMED` | 70 | Sign matches expectation (when directional), Newey-West `p <= 0.05`, BH-FDR `q <= 0.10`, outlier sign consistent, no structural break. |
| `PENDING` | 76 | Empirical p-value / FDR insufficient to confirm or refute without regime break (`PENDING != REFUTED`). |
| `UNSTABLE` | 24 | Subsample half-split beta sign flip (`p <= 0.15`), extreme subsample beta ratio (`> 5x`), or raw/trimmed outlier sign disagreement. |
| `REFUTED` | 3 | Statistically significant (`p <= 0.05`, `q <= 0.10`), stable relationship in the opposite sign of the stated hypothesis with `N >= 60`. |
| `INSUFFICIENT_DATA` | 68 | Aligned trading-session return sample `< 60` (e.g. delisted/distressed entities without 2025–2026 window or monthly series without daily transform). |

### Selected Active Non-Index Empirical Confirmations

| Entity | Factor | Exchange | N | Corr (60d) | Corr (252d) | Beta | Newey-West p | BH-FDR q | Status |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `ExxonMobil Holdings Corp` | `BRENT_CRUDE` | `XNYS` | 252 | +0.6912 | +0.6357 | +0.3097 | 0.000000 | 0.000000 | `CONFIRMED` |
| `HOME DEPOT, INC.` | `US_10Y_YIELD` | `XNYS` | 252 | -0.4378 | -0.4881 | -0.1765 | 0.000000 | 0.000000 | `CONFIRMED` |
| `HOME DEPOT, INC.` | `BRENT_CRUDE` | `XNYS` | 252 | -0.2686 | -0.4769 | -0.2233 | 0.000000 | 0.000000 | `CONFIRMED` |
| `ExxonMobil Holdings Corp` | `US_10Y_YIELD` | `XNYS` | 252 | +0.2327 | +0.3704 | +0.1388 | 0.000000 | 0.000000 | `CONFIRMED` |
| `PROCTER & GAMBLE Co` | `US_10Y_YIELD` | `XNYS` | 252 | -0.4266 | -0.3124 | -0.0855 | 0.000114 | 0.000229 | `CONFIRMED` |
| `Maruti Suzuki India Limited` | `BRENT_CRUDE` | `XNSE` | 252 | -0.0329 | -0.2816 | -0.1310 | 0.000528 | 0.001056 | `CONFIRMED` |
| `Mahindra & Mahindra Limited` | `BRENT_CRUDE` | `XNSE` | 252 | -0.0152 | -0.2714 | -0.1384 | 0.002039 | 0.004078 | `CONFIRMED` |
| `NEXTERA ENERGY INC` | `US_10Y_YIELD` | `XNYS` | 252 | -0.3030 | -0.2519 | -0.0723 | 0.001459 | 0.005836 | `CONFIRMED` |
| `State Bank of India` | `BRENT_CRUDE` | `XNSE` | 252 | -0.1697 | -0.2348 | -0.1060 | 0.000648 | 0.001295 | `CONFIRMED` |

Selected primary market-beta confirmations observed in MariaDB:
- `HDFC Bank Limited` (`NIFTY50_INDEX`): `corr_252 = 0.7773`, `beta = 1.2658`, `CONFIRMED`
- `Larsen & Toubro Limited` (`NIFTY50_INDEX`): `corr_252 = 0.7502`, `beta = 1.3212`, `CONFIRMED`
- `NVIDIA CORP` (`SP500_INDEX`): `corr_252 = 0.7229`, `beta = 2.5101`, `CONFIRMED`

---

## 6. Idempotency & Leakage-Test Verification

1. **Idempotent Database Execution:**
   - Re-running `sync_macro_factor_registry` and `build_and_persist_disclosure_hypotheses` preserved exact counts (`macro_factors: 18 -> 18`, `entity_macro_exposure: 118 -> 118`).
   - Re-running `RollingExposureEngine().run_all_entities(session, as_of_utc=fixed_ts)` evaluated `241` rows while keeping `macro_rolling_exposures` row count unchanged (`723 -> 723`).
2. **Independent Future-Leakage Trap ([test_macro_leakage_traps.py](file:///home/abhisheik/Projects/Trading/tests/macro/test_macro_leakage_traps.py)):**
   - Evaluates an isolated test equity on `pit_research_test` at cutoff `T`, persists baseline statistics, then injects `30` future trading sessions of oppositely correlated prices and macro values, an ALFRED `revision_number = 99` macro restatement published `T + 5d`, and a sign-flipped exposure hypothesis starting at `T + 1d`.
   - Re-evaluation at `as_of_utc = T` produced bit-for-bit identical `input_window_hash`, `corr_60`, `rolling_beta`, `newey_west_p`, `hypothesis_status`, and `expected_sign`.
3. **All 15 Pillar G Scenarios Covered & Verified (`24 passed`):**
   - [test_factor_registry_and_ingestion.py](file:///home/abhisheik/Projects/Trading/tests/macro/test_factor_registry_and_ingestion.py) (`5` tests): catalog coverage, FRED/Treasury parsing, multi-vintage ALFRED mock transport, `select_latest_vintages` leakage prevention, MariaDB idempotent ingestion & vintage query.
   - [test_exposure_hypotheses.py](file:///home/abhisheik/Projects/Trading/tests/macro/test_exposure_hypotheses.py) (`3` tests): Pydantic sign & revenue-share bounds, SEC `FilingSummary.xml` + HTML (`[Line Items]` + `U.S.`) parser, MariaDB `WITHOUT OVERLAPS` rejection, CHECK constraint enforcement (`ck_eme_expected_sign`, `ck_eme_rev_share`), sentinel `9999-12-31 23:59:59.999999`, contiguous interval closing, and bounded closed-interval rerun idempotency.
   - [test_rolling_exposure_and_statistics.py](file:///home/abhisheik/Projects/Trading/tests/macro/test_rolling_exposure_and_statistics.py) (`6` tests): exact Pearson corr & OLS beta formulas, `PENDING` vs `REFUTED`, structural-break `UNSTABLE`, zero-variance & insufficient-count `INSUFFICIENT_DATA`, BH-FDR multiple-testing adjustment, missing-session date alignment & hash reproducibility.
   - [test_macro_leakage_traps.py](file:///home/abhisheik/Projects/Trading/tests/macro/test_macro_leakage_traps.py) (`1` test): end-to-end MariaDB future macro revision, price, and hypothesis leakage trap.
   - [test_phase2_pit_integration.py](file:///home/abhisheik/Projects/Trading/tests/integration/test_phase2_pit_integration.py) (`2` tests) & [test_phase2_pit_verifier.py](file:///home/abhisheik/Projects/Trading/tests/ingestion/test_phase2_pit_verifier.py) (`7` tests): Phase 2 PiT API and live database verification.

---

## 7. Known Scope Boundaries & Readiness for Step 3

- **US Distressed & Delisted Historical Entities (`SVB`, `FRCB`, `BBBYQ`):** Delisted entities without full `252`-session `2025-2026` trading windows are explicitly classified as `INSUFFICIENT_DATA` on missing horizons rather than imputed with zero returns.
- **Periodic Macroeconomic Series (`US_CPI_INDEX`, `INDIA_CPI_INDEX`, `US_FED_FUNDS`, `INDIA_POLICY_RATE`):** Stored with exact ALFRED/FRED publication lags (`source_published_at_utc`) for PiT feature generation in Step 3 (`PurgedWalkForwardValidator`), while daily return-regression rolling exposures evaluate daily series (`DAILY` / `FIRST_DIFF` / `SIMPLE_RETURN`).
- **Step 3 Gate:** All independent Step 2 leakage tests and MariaDB temporal integrity constraints pass; ready for Step 3 upon user direction.
