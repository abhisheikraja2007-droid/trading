# Pillar 5: Event Study Analytical Validation Report

- **Generated At (UTC):** `2026-12-29T21:42:26.917229+00:00`
- **Calculation Version:** `pillar5_v1.0.0`
- **Return Convention:** `T0_OPEN_TO_CLOSE_TK_CLOSE_TO_CLOSE_SIMPLE` (`T=0` open-to-close on first eligible session `next_exec_session_open_utc`; `T+k` close-to-close across exchange trading sessions; `SIMPLE` returns)
- **Total Persisted Result Rows:** `3200`
- **Distinct Events Evaluated:** `800`
- **Distinct Entities Covered:** `41`

## Status Breakdown

| Status | Count |
| --- | ---: |
| `COMPLETE` | 3056 |
| `INCOMPLETE` | 108 |
| `NO_BENCHMARK_DATA` | 36 |

## Horizon Summary (`T=0`, `T+1`, `T+5`, `T+30`)

| Horizon (Trading Sessions) | Events | Market Complete | Sector Complete | Mean Market CAR | Mean Market BHAR | Mean Sector CAR | Mean Sector BHAR | Delisted | Corp Action | Missing Price |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| T+0 | 800 | 764 | 733 | -0.000333 | -0.000333 | 0.000125 | 0.000125 | 0 | 0 | 18 |
| T+1 | 800 | 764 | 733 | 0.000456 | 0.000398 | -0.000155 | -0.000221 | 0 | 1 | 18 |
| T+5 | 800 | 764 | 733 | 0.005472 | 0.005827 | -0.000069 | -0.000048 | 0 | 43 | 18 |
| T+30 | 800 | 764 | 733 | 0.007344 | 0.008095 | 0.003354 | 0.004626 | 0 | 176 | 18 |

## Integrity Guarantees Verified

- **Zero Look-Ahead Anchor:** Every event is anchored strictly to `next_exec_session_open_utc >= published_at_utc`.
- **Separate CAR & BHAR:** `market_car`/`sector_car` accumulate arithmetic daily ARs (`SUM(AR_i,t)`), while `market_bhar`/`sector_bhar` compound geometric holding-period excess returns (`PROD(1+R_i) - PROD(1+R_b)`).
- **PiT Dual Benchmarks:** US events map to S&P 500 (`^GSPC`) and inception-verified SPDR Sector ETFs; India events map to Nifty 50 (`^NSEI`) and Nifty Sectoral Indices resolved from `EntityMetadataHistory` as of `published_at_utc`.
- **No Double-Adjustment & Explicit Missingness:** Adjusted total-return series never re-apply split divisors, and uncomputable/delisted horizons without documented payout remain `NULL` (`INCOMPLETE` / `DELISTED_PARTIAL`) rather than being zero-imputed.
