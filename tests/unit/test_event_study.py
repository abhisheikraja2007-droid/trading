from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

from pit_research.config import get_settings
from pit_research.event_study import (
    EventInput,
    EventStudyCalculator,
    EventStudyConfig,
    PricePoint,
)
from pit_research.ingestion import RawPayloadStore, SecEdgarWorker, YahooFinancePriceProvider


def test_live_aapl_event_study_and_lookahead_guard(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    provider = YahooFinancePriceProvider(store)
    aapl_id = uuid4()
    spy_id = uuid4()

    start_d = date(2024, 1, 1)
    end_d = date(2026, 6, 1)
    aapl_bars, _, _ = provider.fetch_daily_history(aapl_id, "AAPL", "XNAS", "USD", start_d, end_d)
    spy_bars, _, _ = provider.fetch_daily_history(spy_id, "SPY", "XNYS", "USD", start_d, end_d)

    stock_prices = [
        PricePoint(
            trade_date=b.trade_date,
            open=float(b.open) if b.open is not None else None,
            close=float(b.close) if b.close is not None else None,
        )
        for b in aapl_bars
        if b.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN" and not b.is_missing
    ]
    bench_prices = [
        PricePoint(
            trade_date=b.trade_date,
            open=float(b.open) if b.open is not None else None,
            close=float(b.close) if b.close is not None else None,
        )
        for b in spy_bars
        if b.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN" and not b.is_missing
    ]

    edgar = SecEdgarWorker(user_agent=get_settings().sec_user_agent, payload_store=store)
    filings, _ = edgar.fetch_company_filings(
        aapl_id, "0000320193", "XNAS", target_forms={"8-K", "10-Q", "10-K"}, since_date=date(2025, 2, 1)
    )
    eligible_filings = [f for f in filings if f.next_exec_session_date <= date(2026, 5, 1)]
    assert len(eligible_filings) >= 2

    events = [
        EventInput(
            filing_id=uuid4(),
            entity_id=aapl_id,
            symbol="AAPL",
            exchange="XNAS",
            filing_type=f.filing_type,
            published_at_utc=f.published_at_utc,
            next_exec_session_open_utc=f.next_exec_session_open_utc,
            event_date=f.next_exec_session_date,
            stock_prices=stock_prices,
            benchmark_prices=bench_prices,
        )
        for f in eligible_filings[:5]
    ]

    cfg = EventStudyConfig(
        name="Live AAPL SEC Filings",
        market="US",
        benchmark_entity_id=spy_id,
        model_type="MARKET_MODEL",
        return_type="SIMPLE",
        estimation_start=-250,
        estimation_end=-21,
        event_start=-3,
        event_end=3,
        min_estimation_obs=60,
    )
    res = EventStudyCalculator().run(cfg, events)
    assert res.n_events_valid >= 2
    t0_obs = [o for o in res.observations if o.rel_day == 0]
    assert all(o.beta is not None and 0.2 <= o.beta <= 3.0 for o in t0_obs)
    assert res.summary_stats["t0_mean_ar"] is not None

    # Look-ahead rejection check on real prices
    bad_event = events[0].model_copy(
        update={
            "filing_id": uuid4(),
            "published_at_utc": datetime(2026, 5, 1, 20, 0, tzinfo=UTC),
            "next_exec_session_open_utc": datetime(2026, 5, 1, 13, 30, tzinfo=UTC),
        }
    )
    bad_res = EventStudyCalculator().run(cfg, [bad_event])
    assert bad_res.n_events_valid == 0
    assert "Look-ahead violation" in bad_res.skipped_events[0].reason
