# Pillar 5: Event Study Analytical Validation Report

- **Generated At (UTC):** `2026-12-29T22:09:16.440678+00:00`
- **Calculation Version:** `pillar5_v1.0.0`
- **Return Convention:** `T0_OPEN_TO_CLOSE_TK_CLOSE_TO_CLOSE_SIMPLE` (`T=0` open-to-close on first eligible session `next_exec_session_open_utc`; `T+k` close-to-close across exchange trading sessions; `SIMPLE` returns)
- **Total Persisted Result Rows:** `10000`
- **Distinct Events Evaluated:** `2500`
- **Distinct Entities Covered:** `41`

## Status Breakdown

| Status | Count |
| --- | ---: |
| `COMPLETE` | 9684 |
| `INCOMPLETE` | 316 |

## Horizon Summary (`T=0`, `T+1`, `T+5`, `T+30`)

| Horizon (Trading Sessions) | Events | Market Complete | Sector Complete | Mean Market CAR | Mean Market BHAR | Mean Sector CAR | Mean Sector BHAR | Delisted | Corp Action | Missing Price |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| T+0 | 2500 | 2421 | 2421 | -0.000109 | -0.000109 | -0.000165 | -0.000165 | 0 | 12 | 79 |
| T+1 | 2500 | 2421 | 2421 | 0.000685 | 0.000674 | 0.000203 | 0.000187 | 0 | 23 | 79 |
| T+5 | 2500 | 2421 | 2421 | 0.004596 | 0.004691 | 0.001371 | 0.001370 | 0 | 172 | 79 |
| T+30 | 2500 | 2421 | 2421 | 0.008620 | 0.008727 | 0.006109 | 0.006520 | 0 | 473 | 79 |

## Integrity Guarantees Verified

- **Zero Look-Ahead Anchor:** Every event is anchored strictly to `next_exec_session_open_utc >= published_at_utc`.
- **Separate CAR & BHAR:** `market_car`/`sector_car` accumulate arithmetic daily ARs (`SUM(AR_i,t)`), while `market_bhar`/`sector_bhar` compound geometric holding-period excess returns (`PROD(1+R_i) - PROD(1+R_b)`).
- **PiT Dual Benchmarks:** US events map to S&P 500 (`^GSPC`) and inception-verified SPDR Sector ETFs; India events map to Nifty 50 (`^NSEI`) and Nifty Sectoral Indices resolved from `EntityMetadataHistory` as of `published_at_utc`.
- **No Double-Adjustment & Explicit Missingness:** Adjusted total-return series never re-apply split divisors, and uncomputable/delisted horizons without documented payout remain `NULL` (`INCOMPLETE` / `DELISTED_PARTIAL`) rather than being zero-imputed.
