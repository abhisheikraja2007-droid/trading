from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import pytest

from pit_research.event_study import (
    EventInput,
    EventStudyCalculator,
    EventStudyConfig,
    PricePoint,
)


def _generate_synthetic_series(
    event_date: date,
    n_days_before: int = 120,
    n_days_after: int = 10,
    beta: float = 1.2,
    alpha: float = 0.0005,
    t0_shock: float = 0.05,
) -> tuple[list[PricePoint], list[PricePoint]]:
    bench: list[PricePoint] = []
    stock: list[PricePoint] = []
    b_price = 100.0
    s_price = 100.0

    start = event_date - timedelta(days=n_days_before + 60)
    trading_days: list[date] = []
    cur = start
    while len(trading_days) < n_days_before + n_days_after + 10:
        if cur.weekday() < 5:
            trading_days.append(cur)
        cur += timedelta(days=1)

    if event_date not in trading_days:
        trading_days.append(event_date)
        trading_days.sort()
    ev_idx = trading_days.index(event_date)

    for idx, d in enumerate(trading_days):
        rel = idx - ev_idx
        b_ret = 0.002 if idx % 2 == 0 else -0.001
        b_open = b_price
        b_close = b_open * (1.0 + b_ret)

        if rel == 0:
            s_open = s_price
            s_ret = alpha + beta * b_ret + t0_shock
            s_close = s_open * (1.0 + s_ret)
        else:
            s_open = s_price
            s_ret = alpha + beta * b_ret
            s_close = s_open * (1.0 + s_ret)

        bench.append(PricePoint(trade_date=d, open=b_open, close=b_close))
        stock.append(PricePoint(trade_date=d, open=s_open, close=s_close))
        b_price = b_close
        s_price = s_close

    return stock, bench


def test_market_model_exact_recovery_and_t0_shock() -> None:
    ev_date = date(2025, 2, 3)
    stock_p, bench_p = _generate_synthetic_series(ev_date, beta=1.25, alpha=0.001, t0_shock=0.04)

    events = [
        EventInput(
            filing_id=uuid4(),
            entity_id=uuid4(),
            symbol="SYNTH_A",
            exchange="XNYS",
            filing_type="8-K",
            published_at_utc=datetime(2025, 2, 3, 12, 0, tzinfo=UTC),
            next_exec_session_open_utc=datetime(2025, 2, 3, 14, 30, tzinfo=UTC),
            event_date=ev_date,
            stock_prices=stock_p,
            benchmark_prices=bench_p,
        ),
        EventInput(
            filing_id=uuid4(),
            entity_id=uuid4(),
            symbol="SYNTH_B",
            exchange="XNYS",
            filing_type="8-K",
            published_at_utc=datetime(2025, 2, 3, 12, 0, tzinfo=UTC),
            next_exec_session_open_utc=datetime(2025, 2, 3, 14, 30, tzinfo=UTC),
            event_date=ev_date,
            stock_prices=stock_p,
            benchmark_prices=bench_p,
        ),
    ]

    cfg = EventStudyConfig(
        name="Synthetic Validation",
        market="US",
        benchmark_entity_id=uuid4(),
        model_type="MARKET_MODEL",
        return_type="SIMPLE",
        estimation_start=-90,
        estimation_end=-11,
        event_start=-3,
        event_end=3,
        min_estimation_obs=40,
    )
    res = EventStudyCalculator().run(cfg, events)

    assert res.n_events_valid == 2
    assert res.skipped_events == []
    t0_obs = [o for o in res.observations if o.rel_day == 0]
    assert len(t0_obs) == 2
    assert t0_obs[0].alpha == pytest.approx(0.001, abs=1e-6)
    assert t0_obs[0].beta == pytest.approx(1.25, abs=1e-6)
    assert t0_obs[0].abnormal_return == pytest.approx(0.04, abs=1e-5)

    t0_agg = next(d for d in res.daily_aggregates if d.rel_day == 0)
    assert t0_agg.mean_ar == pytest.approx(0.04, abs=1e-5)
    assert t0_agg.mean_car == pytest.approx(0.04, abs=1e-5)


def test_event_study_rejects_lookahead_event() -> None:
    ev_date = date(2025, 2, 3)
    stock_p, bench_p = _generate_synthetic_series(ev_date)
    bad_event = EventInput(
        filing_id=uuid4(),
        entity_id=uuid4(),
        symbol="BAD_EV",
        exchange="XNYS",
        filing_type="8-K",
        published_at_utc=datetime(2025, 2, 3, 18, 0, tzinfo=UTC),
        next_exec_session_open_utc=datetime(2025, 2, 3, 14, 30, tzinfo=UTC),
        event_date=ev_date,
        stock_prices=stock_p,
        benchmark_prices=bench_p,
    )
    cfg = EventStudyConfig(
        name="Lookahead Guard",
        market="US",
        benchmark_entity_id=uuid4(),
        estimation_start=-90,
        estimation_end=-11,
        event_start=-2,
        event_end=2,
        min_estimation_obs=40,
    )
    res = EventStudyCalculator().run(cfg, [bad_event])
    assert res.n_events_valid == 0
    assert len(res.skipped_events) == 1
    assert "Look-ahead violation" in res.skipped_events[0].reason
