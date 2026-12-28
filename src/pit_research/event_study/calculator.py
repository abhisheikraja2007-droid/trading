import math
from collections.abc import Sequence
from datetime import date
from uuid import uuid4

import numpy as np
from scipy import stats

from pit_research.event_study.models import (
    DailyAggregate,
    EventInput,
    EventStudyConfig,
    EventStudyResult,
    ObservationResult,
    PricePoint,
    SkippedEvent,
)


def _compute_return(
    prev_close: float | None, open_p: float | None, close_p: float | None, is_t0: bool, rtype: str
) -> float | None:
    if close_p is None or close_p <= 0:
        return None
    base = open_p if is_t0 else prev_close
    if base is None or base <= 0:
        return None
    ratio = close_p / base
    if rtype == "LOG":
        return math.log(ratio)
    return ratio - 1.0


def _aligned_returns(
    stock_prices: Sequence[PricePoint],
    bench_prices: Sequence[PricePoint],
    event_date: date,
    return_type: str,
) -> list[tuple[int, date, float, float]]:
    stock_map = {p.trade_date: p for p in sorted(stock_prices, key=lambda x: x.trade_date)}
    bench_map = {p.trade_date: p for p in sorted(bench_prices, key=lambda x: x.trade_date)}
    common_dates = sorted(set(stock_map) & set(bench_map))
    if event_date not in common_dates:
        return []
    event_idx = common_dates.index(event_date)

    rows: list[tuple[int, date, float, float]] = []
    for idx in range(1, len(common_dates)):
        d_prev = common_dates[idx - 1]
        d_cur = common_dates[idx]
        rel_day = idx - event_idx
        is_t0 = rel_day == 0
        s_ret = _compute_return(
            stock_map[d_prev].close, stock_map[d_cur].open, stock_map[d_cur].close, is_t0, return_type
        )
        b_ret = _compute_return(
            bench_map[d_prev].close, bench_map[d_cur].open, bench_map[d_cur].close, is_t0, return_type
        )
        if s_ret is not None and b_ret is not None:
            rows.append((rel_day, d_cur, s_ret, b_ret))
    return rows


class EventStudyCalculator:
    def run(self, config: EventStudyConfig, events: Sequence[EventInput]) -> EventStudyResult:
        run_id = uuid4()
        observations: list[ObservationResult] = []
        skipped: list[SkippedEvent] = []
        sar_by_day: dict[int, list[float]] = {}
        patell_var_by_day: dict[int, list[float]] = {}

        for ev in events:
            if ev.next_exec_session_open_utc < ev.published_at_utc:
                skipped.append(
                    SkippedEvent(
                        filing_id=ev.filing_id,
                        symbol=ev.symbol,
                        reason="Look-ahead violation: next_exec_session_open_utc < published_at_utc",
                    )
                )
                continue

            aligned = _aligned_returns(ev.stock_prices, ev.benchmark_prices, ev.event_date, config.return_type)
            est_rows = [r for r in aligned if config.estimation_start <= r[0] <= config.estimation_end]
            evt_rows = [r for r in aligned if config.event_start <= r[0] <= config.event_end]

            expected_evt_days = config.event_end - config.event_start + 1
            if len(est_rows) < config.min_estimation_obs:
                skipped.append(
                    SkippedEvent(
                        filing_id=ev.filing_id,
                        symbol=ev.symbol,
                        reason=f"Insufficient estimation observations ({len(est_rows)} < {config.min_estimation_obs})",
                    )
                )
                continue
            if len(evt_rows) < expected_evt_days:
                skipped.append(
                    SkippedEvent(
                        filing_id=ev.filing_id,
                        symbol=ev.symbol,
                        reason=f"Incomplete event window ({len(evt_rows)}/{expected_evt_days} days)",
                    )
                )
                continue

            est_stock = np.array([r[2] for r in est_rows], dtype=float)
            est_bench = np.array([r[3] for r in est_rows], dtype=float)
            n_est = len(est_rows)

            alpha: float | None = None
            beta: float | None = None
            if config.model_type == "MARKET_MODEL":
                var_m = float(np.var(est_bench, ddof=1))
                if var_m <= 1e-15:
                    skipped.append(
                        SkippedEvent(
                            filing_id=ev.filing_id,
                            symbol=ev.symbol,
                            reason="Zero benchmark variance in estimation window",
                        )
                    )
                    continue
                cov_sm = float(np.cov(est_stock, est_bench, ddof=1)[0, 1])
                beta = cov_sm / var_m
                alpha = float(np.mean(est_stock)) - beta * float(np.mean(est_bench))
                residuals = est_stock - (alpha + beta * est_bench)
                sigma_est = float(np.sqrt(np.sum(residuals**2) / max(n_est - 2, 1)))
                mean_m = float(np.mean(est_bench))
                sum_sq_m = float(np.sum((est_bench - mean_m) ** 2))
            elif config.model_type == "MEAN_ADJUSTED":
                alpha = float(np.mean(est_stock))
                beta = 0.0
                residuals = est_stock - alpha
                sigma_est = float(np.sqrt(np.sum(residuals**2) / max(n_est - 1, 1)))
                mean_m = 0.0
                sum_sq_m = 1.0
            else:
                alpha = 0.0
                beta = 1.0
                residuals = est_stock - est_bench
                sigma_est = float(np.sqrt(np.sum(residuals**2) / max(n_est - 1, 1)))
                mean_m = 0.0
                sum_sq_m = 1.0

            car = 0.0
            cum_stock_simple = 1.0
            cum_exp_simple = 1.0

            for rel_day, t_date, s_ret, b_ret in evt_rows:
                if config.model_type == "MARKET_MODEL":
                    assert alpha is not None and beta is not None
                    exp_ret = alpha + beta * b_ret
                elif config.model_type == "MEAN_ADJUSTED":
                    assert alpha is not None
                    exp_ret = alpha
                else:
                    exp_ret = b_ret

                ar = s_ret - exp_ret
                car += ar

                if config.return_type == "LOG":
                    cum_stock_simple *= math.exp(s_ret)
                    cum_exp_simple *= math.exp(exp_ret)
                else:
                    cum_stock_simple *= 1.0 + s_ret
                    cum_exp_simple *= 1.0 + exp_ret
                bhar = cum_stock_simple - cum_exp_simple

                if sigma_est > 1e-12:
                    if config.model_type == "MARKET_MODEL" and sum_sq_m > 1e-15:
                        adj = math.sqrt(1.0 + 1.0 / n_est + ((b_ret - mean_m) ** 2) / sum_sq_m)
                    else:
                        adj = math.sqrt(1.0 + 1.0 / n_est)
                    sar = ar / (sigma_est * adj)
                    sar_by_day.setdefault(rel_day, []).append(sar)
                    if n_est > 4:
                        patell_var_by_day.setdefault(rel_day, []).append((n_est - 2) / (n_est - 4))

                observations.append(
                    ObservationResult(
                        filing_id=ev.filing_id,
                        entity_id=ev.entity_id,
                        symbol=ev.symbol,
                        event_date=ev.event_date,
                        next_exec_session_open_utc=ev.next_exec_session_open_utc,
                        rel_day=rel_day,
                        trade_date=t_date,
                        stock_return=s_ret,
                        benchmark_return=b_ret,
                        expected_return=exp_ret,
                        abnormal_return=ar,
                        cumulative_abnormal_return=car,
                        buy_and_hold_abnormal_return=bhar,
                        alpha=alpha,
                        beta=beta,
                        estimation_obs_count=n_est,
                    )
                )

        daily_aggs: list[DailyAggregate] = []
        obs_by_day: dict[int, list[ObservationResult]] = {}
        for o in observations:
            obs_by_day.setdefault(o.rel_day, []).append(o)

        for rel_day in sorted(obs_by_day):
            day_obs = obs_by_day[rel_day]
            ars = np.array([o.abnormal_return for o in day_obs], dtype=float)
            cars = np.array([o.cumulative_abnormal_return for o in day_obs], dtype=float)
            bhars = np.array([o.buy_and_hold_abnormal_return for o in day_obs], dtype=float)
            n = len(day_obs)
            mean_ar = float(np.mean(ars))
            mean_car = float(np.mean(cars))
            mean_bhar = float(np.mean(bhars))

            std_ar: float | None = None
            t_stat: float | None = None
            p_val: float | None = None
            if n >= 2:
                std_ar = float(np.std(ars, ddof=1))
                if std_ar > 1e-12:
                    t_stat = mean_ar / (std_ar / math.sqrt(n))
                    p_val = float(2.0 * stats.t.sf(abs(t_stat), df=n - 1))

            patell_z: float | None = None
            bmp_t: float | None = None
            sars = sar_by_day.get(rel_day, [])
            if len(sars) >= 1:
                sar_arr = np.array(sars, dtype=float)
                pvars = patell_var_by_day.get(rel_day, [])
                if len(pvars) == len(sars):
                    denom = math.sqrt(float(np.sum(pvars)))
                    if denom > 1e-12:
                        patell_z = float(np.sum(sar_arr)) / denom
                if len(sars) >= 2:
                    sar_std = float(np.std(sar_arr, ddof=1))
                    if sar_std > 1e-12:
                        bmp_t = float(np.mean(sar_arr)) / (sar_std / math.sqrt(len(sars)))

            daily_aggs.append(
                DailyAggregate(
                    rel_day=rel_day,
                    n_events=n,
                    mean_ar=mean_ar,
                    mean_car=mean_car,
                    mean_bhar=mean_bhar,
                    std_ar=std_ar,
                    cross_sectional_t=t_stat,
                    cross_sectional_p=p_val,
                    patell_z=patell_z,
                    bmp_t=bmp_t,
                )
            )

        t0_agg = next((d for d in daily_aggs if d.rel_day == 0), None)
        end_agg = daily_aggs[-1] if daily_aggs else None
        valid_filings = len({o.filing_id for o in observations})

        summary: dict[str, float | int | str | None] = {
            "n_events_input": len(events),
            "n_events_valid": valid_filings,
            "n_events_skipped": len(skipped),
            "t0_mean_ar": t0_agg.mean_ar if t0_agg else None,
            "t0_bmp_t": t0_agg.bmp_t if t0_agg else None,
            "window_mean_car": end_agg.mean_car if end_agg else None,
            "window_mean_bhar": end_agg.mean_bhar if end_agg else None,
        }

        return EventStudyResult(
            run_id=run_id,
            config=config,
            n_events_input=len(events),
            n_events_valid=valid_filings,
            skipped_events=skipped,
            daily_aggregates=daily_aggs,
            observations=observations,
            summary_stats=summary,
        )
