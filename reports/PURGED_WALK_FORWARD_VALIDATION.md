# Phase 2 Step 3 — Purged Walk-Forward Baseline Validation Report

**Verification Timestamp:** `2026-12-30T18:07:24Z`
**Validation Engine:** [purged_walk_forward.py](file:///home/abhisheik/Projects/Trading/src/validation/purged_walk_forward.py) (`step3_val_v1.0.0`, `step3_feat_v1.0.0`)
**Target:** `T+5` Market-Adjusted Cumulative Abnormal Return (`T5_MARKET_CAR`) and Direction (`T5_DIRECTION`)

---

## 1. Executive Conclusion (Empirical Assessment)

Under strict Point-in-Time feature construction (`feature_as_of_utc <= prediction_as_of_utc`), exchange-calendar label-window purging (`label_window_end_utc < test_start_utc`), and a `5`-trading-session pre-test embargo over **`18,554` real filings (`18,014` labeled `COMPLETE` events; `16,191` out-of-sample test predictions across `5` expanding folds)** spanning `2024-12-30` to `2026-12-15`:

- **No reliable out-of-sample level improvement over zero/mean baselines:** `MODEL_0` (Zero Return: `RMSE = 0.033160`, `R²_OOS = -0.00004`) and `MODEL_1` (Historical Mean: `RMSE = 0.033180`, `R²_OOS = -0.00124`) achieve the lowest out-of-sample prediction error. None of the linear feature models (`MODEL_2`..`MODEL_5`) achieves positive `R²_OOS` (`-0.0277` to `-0.0748`) or improves `RMSE` relative to the zero-return or historical-mean baselines.
- **Marginal ranking lift remains weak relative to fold noise:** Pooled `Spearman Rank IC` shifts modestly from `-0.0056` (`MODEL_2` Market-only) and `+0.0080` (`MODEL_3` Event) to `+0.0172` (`MODEL_5` Event + Forensic + Macro), with cross-fold mean IC `+0.0118 ± 0.0330` and Ridge directional hit rate `50.91%`. Binary `LOGIT_BINARY` direction classification stays near random (`AUROC = 0.5035` for `MODEL_4`, `0.5041` for `MODEL_5`).
- **Entity clustering eliminates apparent forensic spread significance:** Across `16,191` pooled out-of-sample events, filings with an active prior deterministic forensic flag exhibit `+0.001349` (`+13.5 bps`) higher mean `T+5 CAR` than unflagged events. Treating filings as independent yields Welch `t = +2.431`, whereas clustering standard errors by `entity_id` reduces the statistic to **`t = +0.764`** (and the spread reverses sign across folds: `+36.6 bps`, `+22.4 bps`, `-36.9 bps`, `+37.2 bps`, `-46.1 bps`).

**Result:** Phase 1 event features and Phase 2 forensic/macro features do **not** provide statistically reliable out-of-sample `T+5 CAR` predictive improvement over simple baselines on this `2025–2026` dual-market sample. All `10` persisted MariaDB validation runs pass every chronological, purge, embargo, preprocessing, and feature-availability leakage audit (`0` violations across `640,546` source records).

---

## 2. Target Methodology & Label Availability Specification

Inherited directly from [pillar5.py](file:///home/abhisheik/Projects/Trading/src/pit_research/event_study/pillar5.py):

- **Event Anchor (`prediction_as_of_utc` / `event_start_utc`):** `next_exec_session_open_utc`, strictly verified `>= published_at_utc` of the source filing.
- **Return Observation Convention (`T0_OPEN_TO_CLOSE_TK_CLOSE_TO_CLOSE_SIMPLE`):**
  - `T = 0`: simple return from `T=0` open (`open * adjusted_close / close` when using split/dividend total-return adjusted prices) to `T=0` close.
  - `T + 1 .. T + 5`: close-to-close simple returns on consecutive exchange trading sessions (`(P_k / P_{k-1}) - 1`).
- **Benchmark Selection:** Broad market index per listing exchange (`^GSPC` for `XNYS`/`XNAS`; `^NSEI` for `XNSE`/`XBOM`).
- **CAR vs BHAR Separation:** `CAR(0, 5) = SUM_{k=0..5} (R_stock,k - R_bench,k)` is used strictly as the regression target (`BHAR` is stored separately in `event_study_results` and never mixed with `CAR`).
- **Corporate Action & Missing-Return Policy:** `SPLIT_AND_DIVIDEND_TOTAL_RETURN` prices avoid split double-adjustment; `540` events with `INCOMPLETE` windows remain excluded (`result_status != 'COMPLETE'`) and are never zero-imputed.
- **Label Window & Availability (`compute_label_window_utc`):** `label_window_start_utc = next_exec_session_open_utc`; `label_window_end_utc = label_available_at_utc = session_close_utc` of the 5th subsequent trading day on the event's `exchange_calendar`.

---

## 3. Feature Registry & Availability Governance

Implemented in [features.py](file:///home/abhisheik/Projects/Trading/src/validation/features.py) (`25` features across `4` groups; zero future data permitted):

| Group | Experiment Entry | Features Included | Source Tables | Availability Enforcement |
| --- | --- | --- | --- | --- |
| Baselines | `MODEL_0`, `MODEL_1` | Zero (`0.0`) / Train Historical Mean | `event_study_results` | `label_available_at_utc < test_start_utc` |
| `MARKET_ONLY` (5) | `MODEL_2`..`MODEL_5` | `trailing_ret_20d`, `trailing_ret_5d`, `trailing_vol_20d`, `trailing_price_missing`, `is_us_market` | `eod_prices`, `filings` | `trade_date < event_anchor_date AND timestamp <= T`; train-only median imputation |
| `PHASE1_EVENT` (4) | `MODEL_3`..`MODEL_5` | `is_periodic_10k_10q`, `is_current_8k_or_corp_ann`, `is_insider_form4`, `entity_prior_event_count_90d` | `filings` | `published_at_utc <= T` (`[T-90d, T)` for prior count) |
| `FORENSIC_FLAG` (8) | `MODEL_4`..`MODEL_5` | `prior_flag_count`, `prior_high_crit_flags`, `prior_critical_flags`, `prior_auditor_flags`, `prior_restatement_flags`, `prior_pledge_insider_flags`, `has_active_forensic_flag`, `latest_flag_severity_score` | `forensic_flags` | `TRIGGERED` flags with `next_exec_session_open_utc <= T AND published_at_utc <= T` |
| `MACRO_EXPOSURE` (8) | `MODEL_5` | `macro_beta_vix`, `macro_beta_rates`, `macro_beta_mkt`, `macro_beta_brent`, `macro_beta_usdinr`, `macro_beta_missing_count`, `has_confirmed_macro_exposure`, `us_rev_geo_share_pct` | `macro_rolling_exposures`, `entity_macro_exposure` | `as_of_utc <= T AND valid_from <= T < valid_to`; `evidence_published_at_utc <= T` |

---

## 4. Expanding Purged Splitting, Embargo, and Preprocessing Protocol

- **Chronological Trading-Session Splitting ([splitter.py](file:///home/abhisheik/Projects/Trading/src/validation/splitter.py)):** Events are grouped strictly by `prediction_as_of_utc` (`2024-12-30` to `2026-12-15`) into `5` expanding training windows and disjoint chronological test blocks.
- **Label-Window Purging:** Any training observation whose actual `label_window_end_utc >= test_start_utc` OR `label_available_at_utc >= test_start_utc` is removed (`966` total observations purged across `5` folds).
- **Trading-Session Embargo (`embargo_sessions = 5`):** Using `shift_trading_sessions_utc(test_start_utc, -5)` on the canonical exchange session calendar, an additional `938` matured observations whose `T+5` labels ended within `5` trading sessions of `test_start_utc` were embargoed to guard against short-horizon serial correlation and clustered filing autocorrelation (`embargo_end_utc` also tracks post-test `T + 5` sessions).
- **Training-Only Preprocessing & Inner Hyperparameter Selection ([baselines.py](file:///home/abhisheik/Projects/Trading/src/validation/baselines.py)):** `TrainOnlyPreprocessor` fits missing-value medians, zero-variance feature pruning, and z-score mean/std strictly on `train_effective`. For Ridge models, `alpha` in `(0.5, 2.0, 10.0, 50.0, 200.0)` is selected exclusively on an inner `75%/25%` chronologically purged split inside `train_effective` (recording `inner_cv_max_label_utc < test_start_utc`; selected `alpha = 200.0` across folds except `MODEL_4` Fold 1 `alpha = 2.0`).

---

## 5. Out-of-Sample Experimental Results (`N = 16,191` Test Events)

### A. Continuous Return Experiments (`T5_MARKET_CAR`, `embargo = 5` Trading Sessions)

| Experiment | Model | Features | RMSE | MAE | R²_OOS | Spearman IC | Dir Hit Rate | `ΔRMSE` vs Zero | `ΔRMSE` vs Mkt | `ΔIC` vs Mkt | Folds Beating Mkt RMSE | Audit |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `MODEL_0` | `ZERO_BASELINE` | 0 | **0.033160** | **0.024466** | **-0.00004** | — | 0.00% | `0.000000` | `-0.000456` | — | 4 / 5 | PASS |
| `MODEL_1` | `HIST_MEAN_BASELINE` | 0 | 0.033180 | 0.024483 | -0.00124 | +0.00144 | 49.74% | `+0.000020` | `-0.000436` | `+0.00706` | 4 / 5 | PASS |
| `MODEL_2` | `RIDGE` (Market) | 5 | 0.033616 | 0.024813 | -0.02771 | -0.00561 | 49.62% | `+0.000456` | `0.000000` | `0.00000` | — | PASS |
| `MODEL_3` | `RIDGE` (+P1 Event) | 9 | 0.033836 | 0.025059 | -0.04125 | +0.00799 | 49.89% | `+0.000676` | `+0.000221` | `+0.01360` | 1 / 5 | PASS |
| `MODEL_4` | `RIDGE` (+Forensics) | 17 | 0.034129 | 0.025226 | -0.05934 | +0.00312 | 50.77% | `+0.000969` | `+0.000513` | `+0.00874` | 0 / 5 | PASS |
| `MODEL_5` | `RIDGE` (+Macro) | 25 | 0.034377 | 0.025462 | -0.07480 | **+0.01723** | **50.91%** | `+0.001217` | `+0.000761` | `+0.02285` | 1 / 5 | PASS |

Pooled sample summary (`MODEL_0`–`MODEL_5`):
- `sample_count = 16,191` (`positive_count = 8,054`, `negative_count = 8,137`)
- `mean_t5_car = +0.000212` (`mean_t5_car_clustered_se = 0.000753`)
- `flagged_vs_unflagged_car_spread = +0.001349` (`Welch t = +2.4310`, `entity_clustered_t = +0.7640`, basis: `FORENSIC_FLAGGED_VS_UNFLAGGED`)
- `total_purged = 966`, `total_embargoed = 938`

### B. Binary Direction Classification (`T5_DIRECTION`, `LOGIT_BINARY`, `N = 16,191`)

| Experiment | Hit Rate | Spearman Prob IC | AUROC | R²_OOS | Audit |
| --- | ---: | ---: | ---: | ---: | --- |
| `MODEL_2` (Market) | 49.49% | -0.01467 | 0.4915 | -1.0204 | PASS |
| `MODEL_3` (+Event) | 49.49% | +0.00117 | 0.5007 | -1.0204 | PASS |
| `MODEL_4` (+Forensics) | **50.36%** | +0.00609 | 0.5035 | -0.9858 | PASS |
| `MODEL_5` (+Macro) | 49.60% | **+0.00718** | **0.5041** | -1.0162 | PASS |

### C. Fold-Level Breakdown (`MODEL_0` Baseline vs `MODEL_5` Full Feature Stack)

| Fold | Test Window | Raw Train | Purged | Embargoed | Eff Train | Test N (`+`/`-`) | Mean T+5 CAR (±Cl SE) | Flagged Spread (Cl t) | `MODEL_0` RMSE | `MODEL_5` RMSE | `MODEL_5` R² | `MODEL_5` IC |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | `2025-03-12..2025-07-14` | 1,823 | 126 | 191 | 1,506 | 3,249 (`1624/1625`) | -0.00043 (±0.00133) | +0.00366 (`+1.40`) | 0.03107 | 0.03595 | -0.3385 | -0.0005 |
| 1 | `2025-07-14..2025-11-20` | 5,072 | 168 | 195 | 4,709 | 3,261 (`1618/1643`) | +0.00066 (±0.00141) | +0.00224 (`+0.63`) | 0.02910 | 0.02947 | -0.0263 | +0.0617 |
| 2 | `2025-11-20..2026-03-30` | 8,333 | 198 | 209 | 7,926 | 3,253 (`1633/1620`) | +0.00028 (±0.00166) | -0.00369 (`-1.04`) | 0.03167 | 0.03202 | -0.0228 | +0.0176 |
| 3 | `2026-03-30..2026-08-03` | 11,586 | 215 | 201 | 11,170 | 3,306 (`1603/1703`) | -0.00039 (±0.00159) | +0.00372 (`+0.70`) | 0.03602 | 0.03624 | -0.0126 | +0.0094 |
| 4 | `2026-08-03..2026-12-15` | 14,892 | 259 | 142 | 14,491 | 3,122 (`1576/1546`) | +0.00097 (±0.00249) | -0.00461 (`-1.49`) | 0.03735 | 0.03765 | -0.0170 | -0.0292 |

### D. Sub-Market Split Verification (`US` vs `IN`, `4` Folds, `embargo = 5`)

| Market | Total Events | Labeled `COMPLETE` | Test N | `MODEL_0` RMSE | `MODEL_5` RMSE | `MODEL_5` IC | `MODEL_5` Logit AUROC | Forensic Spread (Clust t) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `US` (`XNYS`/`XNAS`) | 4,149 | 4,149 | 3,869 | **0.038428** | 0.041146 | +0.0381 | **0.5185** | +0.014654 (`+0.834`) |
| `IN` (`XNSE`/`XBOM`) | 14,405 | 13,865 | 12,474 | **0.031923** | 0.044595 | +0.0363 | 0.5048 | +0.001127 (`+0.595`) |

---

## 6. Leakage & Feature Availability Audit Verification

1. **Production Feature Availability Audit (`MODEL_5`):**
   - Verified `18,014` labeled events and `640,546` backing source records (`filings`: `18,014`, `forensic_flags`: `500,392`, `macro_rolling_exposures`: `86,200`, `entity_macro_exposure`: `24,938`, `eod_prices`: `11,002`) with **`0` timestamp or look-ahead violations**.
   - Every persisted run in `validation_experiment_runs` (`10` runs across `MODEL_0`..`MODEL_5` Ridge + `MODEL_2`..`MODEL_5` Logit) passed `audit_walk_forward_folds` (`leakage_audit_passed = True`, `6` structural/temporal checks per run).
2. **All 8 Contaminated Future-Leakage Traps Tested & Passed ([test_leakage_traps_step3.py](file:///home/abhisheik/Projects/Trading/tests/validation/test_leakage_traps_step3.py)):**
   1. Future filing published after `prediction_as_of_utc` -> excluded in feature construction and rejected by `LeakageGuard`.
   2. Future Form 4 / insider pledge signal -> excluded and flagged (`FUTURE_SOURCE_RECORD` / `FUTURE_PUBLICATION_TIMESTAMP`).
   3. Future macro rolling observation / hypothesis -> excluded and rejected.
   4. Amended `10-K/A` statement published later -> excluded from earlier predictions and rejected when injected into provenance.
   5. Overlapping `T+5` training label (`label_available_at_utc >= test_start_utc`) -> purged by `ExpandingPurgedSplitter` and caught as `OVERLAPPING_TRAINING_LABEL`.
   6. Future benchmark / price bar (`trade_date >= anchor_date`) -> excluded and rejected.
   7. Future normalization / scaler fit -> caught as `FUTURE_PREPROCESSOR_FIT` / `FUTURE_SCALER_ANCHOR`.
   8. Future hyperparameter selection (`inner_cv_max_label_utc >= test_start_utc`) -> caught as `FUTURE_HPARAM_SELECTION`; modifying future fold records verified to leave Fold 0 out-of-sample predictions bit-for-bit identical.

---

## 7. Verification Commands & Persistence Summary

- **Database Schema:** Alembic migration [0010_step3_validation.py](file:///home/abhisheik/Projects/Trading/migrations/versions/0010_step3_validation.py) verified via `upgrade -> downgrade -> upgrade` roundtrip on `pit_research_test` and applied cleanly to `pit_research`.
- **Static Analysis:** `uv run --no-sync ruff check src tests migrations scripts` and `uv run --no-sync mypy src` pass with `0` errors across `76` source files.
- **Automated Tests:** `tests/validation/` (`9` tests across splitting, train-only preprocessing, all `10` metrics, MariaDB persistence, and all `8` leakage traps) plus regression suites pass with zero failures.
- **FastAPI Endpoints:** `/api/phase2/overview` reports `step3_experiment_runs: 10`, and `/api/phase2/predictive` returns all `10` persisted Step 3 experiment summaries alongside baseline validation runs.
