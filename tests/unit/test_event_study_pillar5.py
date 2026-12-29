import math
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

from pit_research.calendars import map_to_next_exec_session
from pit_research.config import get_settings
from pit_research.event_study.pillar5 import (
    CorporateActionWindowEvent,
    HorizonEventStudyEngine,
    HorizonStudyInput,
    MetadataStateInterval,
    PriceBar,
    resolve_pit_benchmarks,
)
from pit_research.ingestion import RawPayloadStore, SecEdgarWorker, YahooFinancePriceProvider


def _biz_dates(start: date, count: int) -> list[date]:
    out: list[date] = []
    cur = start
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur)
        cur = date.fromordinal(cur.toordinal() + 1)
    return out


def test_math_fixture_hand_calculated_car_vs_bhar_and_negative_returns() -> None:
    sessions = _biz_dates(date(2025, 1, 6), 8)
    event_date = sessions[1]
    t0_open = datetime(2025, 1, 7, 14, 30, tzinfo=UTC)
    pub_utc = datetime(2025, 1, 6, 21, 15, tzinfo=UTC)

    stock_bars = [
        PriceBar(trade_date=sessions[0], open=99.0, close=100.0, raw_close=100.0, adjusted_close=100.0),
        PriceBar(trade_date=sessions[1], open=100.0, close=110.0, raw_close=110.0, adjusted_close=110.0),
        PriceBar(trade_date=sessions[2], open=110.0, close=99.0, raw_close=99.0, adjusted_close=99.0),
        PriceBar(trade_date=sessions[3], open=99.0, close=118.8, raw_close=118.8, adjusted_close=118.8),
        PriceBar(trade_date=sessions[4], open=118.8, close=118.8, raw_close=118.8, adjusted_close=118.8),
        PriceBar(trade_date=sessions[5], open=118.8, close=106.92, raw_close=106.92, adjusted_close=106.92),
        PriceBar(trade_date=sessions[6], open=106.92, close=106.92, raw_close=106.92, adjusted_close=106.92),
    ]
    mkt_bars = [
        PriceBar(trade_date=sessions[0], open=200.0, close=200.0, raw_close=200.0, adjusted_close=200.0),
        PriceBar(trade_date=sessions[1], open=200.0, close=204.0, raw_close=204.0, adjusted_close=204.0),
        PriceBar(trade_date=sessions[2], open=204.0, close=204.0, raw_close=204.0, adjusted_close=204.0),
        PriceBar(trade_date=sessions[3], open=204.0, close=214.2, raw_close=214.2, adjusted_close=214.2),
        PriceBar(trade_date=sessions[4], open=214.2, close=214.2, raw_close=214.2, adjusted_close=214.2),
        PriceBar(trade_date=sessions[5], open=214.2, close=224.91, raw_close=224.91, adjusted_close=224.91),
        PriceBar(trade_date=sessions[6], open=224.91, close=224.91, raw_close=224.91, adjusted_close=224.91),
    ]
    sec_bars = [
        PriceBar(trade_date=d, open=100.0, close=100.0, raw_close=100.0, adjusted_close=100.0)
        for d in sessions[:7]
    ]

    inp = HorizonStudyInput(
        event_id=uuid4(),
        entity_id=uuid4(),
        ticker="MATH_UNIT",
        market="US",
        exchange="XNAS",
        published_at_utc=pub_utc,
        next_exec_session_open_utc=t0_open,
        event_date=event_date,
        stock_bars=stock_bars,
        market_benchmark_bars=mkt_bars,
        sector_benchmark_bars=sec_bars,
        session_dates=sessions,
        metadata_intervals=[
            MetadataStateInterval(
                valid_from=datetime(2020, 1, 1, tzinfo=UTC),
                valid_to=None,
                listing_status="ACTIVE",
                sector="Information Technology",
            )
        ],
        horizons=(0, 1, 5),
    )

    outputs = HorizonEventStudyEngine().evaluate_event(inp)
    by_h = {o.horizon_days: o for o in outputs}

    h0 = by_h[0]
    assert h0.result_status == "COMPLETE"
    assert h0.benchmark_id == "^GSPC"
    assert h0.sector_benchmark_id == "XLK"
    assert math.isclose(h0.market_adjusted_ar or 0.0, 0.08, rel_tol=1e-9, abs_tol=1e-12)
    assert math.isclose(h0.market_car or 0.0, 0.08, rel_tol=1e-9, abs_tol=1e-12)
    assert math.isclose(h0.market_bhar or 0.0, 0.08, rel_tol=1e-9, abs_tol=1e-12)

    h1 = by_h[1]
    assert math.isclose(h1.market_adjusted_ar or 0.0, -0.10, rel_tol=1e-9, abs_tol=1e-12)
    assert math.isclose(h1.market_car or 0.0, -0.02, rel_tol=1e-9, abs_tol=1e-12)
    assert math.isclose(h1.market_bhar or 0.0, -0.03, rel_tol=1e-9, abs_tol=1e-12)
    assert not math.isclose(h1.market_car or 0.0, h1.market_bhar or 0.0, abs_tol=1e-4)

    expected_car5 = 0.08 - 0.10 + 0.15 + 0.0 - 0.15 + 0.0
    expected_bhar5 = (1.10 * 0.90 * 1.20 * 1.0 * 0.90 * 1.0 - 1.0) - (1.02 * 1.0 * 1.05 * 1.0 * 1.05 * 1.0 - 1.0)
    h5 = by_h[5]
    assert h5.result_status == "COMPLETE"
    assert math.isclose(h5.market_car or 0.0, expected_car5, rel_tol=1e-9, abs_tol=1e-12)
    assert math.isclose(h5.market_bhar or 0.0, expected_bhar5, rel_tol=1e-9, abs_tol=1e-12)


def test_math_fixture_zero_invalid_price_corporate_actions_and_delisting() -> None:
    sessions = _biz_dates(date(2025, 2, 3), 8)
    event_date = sessions[1]

    invalid_stock = [
        PriceBar(trade_date=sessions[1], open=0.0, close=10.0, raw_close=10.0, adjusted_close=10.0),
        PriceBar(trade_date=sessions[2], open=10.0, close=11.0, raw_close=11.0, adjusted_close=11.0),
    ]
    mkt_bars = [
        PriceBar(trade_date=d, open=100.0, close=100.0, raw_close=100.0, adjusted_close=100.0)
        for d in sessions
    ]
    inv_inp = HorizonStudyInput(
        event_id=uuid4(),
        entity_id=uuid4(),
        ticker="ZERO_OPEN",
        market="US",
        exchange="XNYS",
        published_at_utc=datetime(2025, 2, 3, 21, 0, tzinfo=UTC),
        next_exec_session_open_utc=datetime(2025, 2, 4, 14, 30, tzinfo=UTC),
        event_date=event_date,
        stock_bars=invalid_stock,
        market_benchmark_bars=mkt_bars,
        session_dates=sessions,
        horizons=(0, 1),
    )
    inv_out = HorizonEventStudyEngine().evaluate_event(inv_inp)
    assert all(r.result_status == "INVALID_PRICE" for r in inv_out)
    assert all(r.market_car is None and r.missing_price_data for r in inv_out)

    split_raw_bars = [
        PriceBar(
            trade_date=sessions[1],
            open=100.0,
            close=100.0,
            raw_close=100.0,
            adjusted_close=25.0,
            adjustment_method="RAW_UNADJUSTED",
        ),
        PriceBar(
            trade_date=sessions[2],
            open=25.0,
            close=27.5,
            raw_close=27.5,
            adjusted_close=27.5,
            adjustment_method="RAW_UNADJUSTED",
        ),
    ]
    raw_split_inp = HorizonStudyInput(
        event_id=uuid4(),
        entity_id=uuid4(),
        ticker="RAW_SPLIT",
        market="US",
        exchange="XNAS",
        published_at_utc=datetime(2025, 2, 3, 21, 0, tzinfo=UTC),
        next_exec_session_open_utc=datetime(2025, 2, 4, 14, 30, tzinfo=UTC),
        event_date=event_date,
        stock_bars=split_raw_bars,
        market_benchmark_bars=mkt_bars,
        session_dates=sessions,
        corporate_actions=[
            CorporateActionWindowEvent(
                action_type="SPLIT",
                ex_date=sessions[2],
                split_ratio=4.0,
                adjustment_methodology="RAW_UNADJUSTED",
            )
        ],
        horizons=(1,),
        price_basis="RAW_UNADJUSTED",
    )
    raw_res = HorizonEventStudyEngine().evaluate_event(raw_split_inp)[0]
    assert raw_res.result_status == "COMPLETE"
    assert raw_res.corporate_action_in_window is True
    assert math.isclose(raw_res.market_car or 0.0, 0.10, rel_tol=1e-9, abs_tol=1e-12)

    delist_buyout_inp = HorizonStudyInput(
        event_id=uuid4(),
        entity_id=uuid4(),
        ticker="DELIST_PAY",
        market="US",
        exchange="XNYS",
        published_at_utc=datetime(2025, 2, 3, 21, 0, tzinfo=UTC),
        next_exec_session_open_utc=datetime(2025, 2, 4, 14, 30, tzinfo=UTC),
        event_date=event_date,
        stock_bars=[
            PriceBar(trade_date=sessions[1], open=50.0, close=50.0, raw_close=50.0, adjusted_close=50.0),
        ],
        market_benchmark_bars=mkt_bars,
        session_dates=sessions,
        corporate_actions=[
            CorporateActionWindowEvent(
                action_type="ACQUISITION",
                ex_date=sessions[2],
                effective_date=sessions[2],
                delisting_payout_price=55.0,
            )
        ],
        metadata_intervals=[
            MetadataStateInterval(
                valid_from=datetime(2020, 1, 1, tzinfo=UTC),
                valid_to=datetime(2025, 2, 5, tzinfo=UTC),
                listing_status="ACTIVE",
                sector="Financials",
            ),
            MetadataStateInterval(
                valid_from=datetime(2025, 2, 5, tzinfo=UTC),
                valid_to=None,
                listing_status="ACQUIRED",
                sector="Financials",
            ),
        ],
        horizons=(5,),
    )
    delist_res = HorizonEventStudyEngine().evaluate_event(delist_buyout_inp)[0]
    assert delist_res.delisted_in_window is True
    assert delist_res.corporate_action_in_window is True
    assert delist_res.result_status == "DELISTED_PARTIAL"
    assert delist_res.data_quality_flags["delisting_return_applied"] is True
    assert math.isclose(delist_res.market_car or 0.0, 0.10, rel_tol=1e-9, abs_tol=1e-12)

    delist_nopay_inp = delist_buyout_inp.model_copy(
        update={
            "corporate_actions": [
                CorporateActionWindowEvent(action_type="DELISTING", ex_date=sessions[2], effective_date=sessions[2])
            ]
        }
    )
    nopay_res = HorizonEventStudyEngine().evaluate_event(delist_nopay_inp)[0]
    assert nopay_res.delisted_in_window is True
    assert nopay_res.result_status == "DELISTED_PARTIAL"
    assert nopay_res.market_car is None
    assert nopay_res.market_bhar is None


def test_pit_sector_benchmark_inception_and_lookahead_guard() -> None:
    meta = [
        MetadataStateInterval(
            valid_from=datetime(2015, 1, 1, tzinfo=UTC),
            valid_to=None,
            listing_status="ACTIVE",
            sector="Communication Services",
        )
    ]
    broad, sec_before, flags = resolve_pit_benchmarks(
        "US", meta, datetime(2018, 1, 10, 14, 0, tzinfo=UTC), date(2018, 1, 10)
    )
    assert broad.benchmark_id == "^GSPC"
    assert sec_before is None
    assert flags["sector_benchmark_not_yet_incepted"] is True

    _, sec_after, _ = resolve_pit_benchmarks(
        "US", meta, datetime(2019, 1, 10, 14, 0, tzinfo=UTC), date(2019, 1, 10)
    )
    assert sec_after is not None and sec_after.benchmark_id == "XLC"

    la_inp = HorizonStudyInput(
        event_id=uuid4(),
        entity_id=uuid4(),
        ticker="AAPL",
        market="US",
        exchange="XNAS",
        published_at_utc=datetime(2025, 2, 4, 15, 0, tzinfo=UTC),
        next_exec_session_open_utc=datetime(2025, 2, 4, 14, 30, tzinfo=UTC),
        event_date=date(2025, 2, 4),
        stock_bars=[],
        market_benchmark_bars=[],
        horizons=(0, 1),
    )
    la_out = HorizonEventStudyEngine().evaluate_event(la_inp)
    assert all(r.result_status == "LOOKAHEAD_REJECTED" for r in la_out)


def test_historical_live_fixture_aapl_split_no_double_adjustment(tmp_path: Path) -> None:
    settings = get_settings()
    store = RawPayloadStore(tmp_path)
    provider = YahooFinancePriceProvider(store)
    aapl_id = uuid4()
    spy_id = uuid4()
    xlk_id = uuid4()

    aapl_bars, aapl_actions, _ = provider.fetch_daily_history(
        aapl_id, "AAPL", "XNAS", "USD", date(2020, 7, 15), date(2020, 10, 15)
    )
    spy_bars, _, _ = provider.fetch_daily_history(
        spy_id, "SPY", "XNYS", "USD", date(2020, 7, 15), date(2020, 10, 15)
    )
    xlk_bars, _, _ = provider.fetch_daily_history(
        xlk_id, "XLK", "XNYS", "USD", date(2020, 7, 15), date(2020, 10, 15)
    )
    if not aapl_bars or not spy_bars or not xlk_bars:
        return

    edgar = SecEdgarWorker(user_agent=settings.sec_user_agent, payload_store=store)
    filings, _ = edgar.fetch_company_filings(
        aapl_id, "0000320193", "XNAS", target_forms={"10-Q"}, since_date=date(2020, 7, 1)
    )
    july_10q = next((f for f in filings if f.published_at_utc.date() <= date(2020, 8, 15)), None)
    assert july_10q is not None
    exec_map = map_to_next_exec_session("XNAS", july_10q.published_at_utc)

    def _to_bars(items: list) -> list[PriceBar]:
        raw_map = {b.trade_date: b.close for b in items if b.adjustment_method == "RAW_UNADJUSTED"}
        return [
            PriceBar(
                trade_date=b.trade_date,
                open=float(b.open) if b.open is not None else None,
                close=float(b.close) if b.close is not None else None,
                raw_close=float(raw_map[b.trade_date]) if raw_map.get(b.trade_date) is not None else None,
                adjusted_close=float(b.adjusted_close) if b.adjusted_close is not None else None,
                adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                is_missing=b.is_missing,
            )
            for b in items
            if b.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN"
        ]

    inp = HorizonStudyInput(
        event_id=uuid4(),
        entity_id=aapl_id,
        ticker="AAPL",
        market="US",
        exchange="XNAS",
        published_at_utc=july_10q.published_at_utc,
        next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
        event_date=exec_map.next_exec_session_date,
        benchmark_id="SPY",
        stock_bars=_to_bars(aapl_bars),
        market_benchmark_bars=_to_bars(spy_bars),
        sector_benchmark_bars=_to_bars(xlk_bars),
        metadata_intervals=[
            MetadataStateInterval(
                valid_from=datetime(2000, 1, 1, tzinfo=UTC),
                valid_to=None,
                listing_status="ACTIVE",
                sector="Information Technology",
            )
        ],
        corporate_actions=[
            CorporateActionWindowEvent(
                action_type=a.action_type,
                ex_date=a.ex_date,
                split_ratio=float(a.split_ratio) if a.split_ratio is not None else None,
                cash_amount=float(a.cash_amount) if a.cash_amount is not None else None,
            )
            for a in aapl_actions
        ],
        horizons=(0, 1, 5, 30),
    )

    outputs = HorizonEventStudyEngine().evaluate_event(inp)
    by_h = {o.horizon_days: o for o in outputs}
    assert by_h[30].result_status == "COMPLETE"
    assert by_h[30].corporate_action_in_window is True
    assert by_h[30].data_quality_flags["double_adjustment_prevented"] is True
    assert by_h[30].sector_benchmark_id == "XLK"
    assert by_h[30].sector_car is not None and by_h[30].sector_bhar is not None
    assert abs(by_h[30].market_bhar or 0.0) < 0.75


def test_historical_live_fixture_india_yesbank_reconstruction(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    provider = YahooFinancePriceProvider(store)
    yes_id = uuid4()
    nsei_id = uuid4()
    fin_id = uuid4()

    yes_bars, _, _ = provider.fetch_daily_history(
        yes_id, "YESBANK.NS", "XNSE", "INR", date(2020, 2, 1), date(2020, 5, 15)
    )
    nsei_bars, _, _ = provider.fetch_daily_history(
        nsei_id, "^NSEI", "XNSE", "INR", date(2020, 2, 1), date(2020, 5, 15)
    )
    fin_bars, _, _ = provider.fetch_daily_history(
        fin_id, "NIFTY_FIN_SERVICE.NS", "XNSE", "INR", date(2020, 2, 1), date(2020, 5, 15)
    )
    assert len(yes_bars) > 20 and len(nsei_bars) > 20

    def _to_bars(items: list) -> list[PriceBar]:
        raw_map = {b.trade_date: b.close for b in items if b.adjustment_method == "RAW_UNADJUSTED"}
        return [
            PriceBar(
                trade_date=b.trade_date,
                open=float(b.open) if b.open is not None else None,
                close=float(b.close) if b.close is not None else None,
                raw_close=float(raw_map[b.trade_date]) if raw_map.get(b.trade_date) is not None else None,
                adjusted_close=float(b.adjusted_close) if b.adjusted_close is not None else None,
                adjustment_method="SPLIT_AND_DIVIDEND_TOTAL_RETURN",
                is_missing=b.is_missing,
            )
            for b in items
            if b.adjustment_method == "SPLIT_AND_DIVIDEND_TOTAL_RETURN"
        ]

    pub_utc = datetime(2020, 3, 6, 12, 0, tzinfo=UTC)
    exec_map = map_to_next_exec_session("XNSE", pub_utc)
    inp = HorizonStudyInput(
        event_id=uuid4(),
        entity_id=yes_id,
        ticker="YESBANK",
        market="IN",
        exchange="XNSE",
        published_at_utc=pub_utc,
        next_exec_session_open_utc=exec_map.next_exec_session_open_utc,
        event_date=exec_map.next_exec_session_date,
        stock_bars=_to_bars(yes_bars),
        market_benchmark_bars=_to_bars(nsei_bars),
        sector_benchmark_bars=_to_bars(fin_bars),
        metadata_intervals=[
            MetadataStateInterval(
                valid_from=datetime(2005, 7, 12, 3, 45, tzinfo=UTC),
                valid_to=datetime(2020, 3, 13, 3, 45, tzinfo=UTC),
                listing_status="ACTIVE",
                sector="Financial Services",
            ),
            MetadataStateInterval(
                valid_from=datetime(2020, 3, 13, 3, 45, tzinfo=UTC),
                valid_to=None,
                listing_status="ACTIVE",
                sector="Financial Services",
            ),
        ],
        corporate_actions=[
            CorporateActionWindowEvent(
                action_type="RECONSTRUCTION",
                ex_date=date(2020, 3, 13),
                effective_date=date(2020, 3, 13),
                announced_at=pub_utc,
            )
        ],
        horizons=(0, 1, 5, 30),
    )

    outputs = HorizonEventStudyEngine().evaluate_event(inp)
    by_h = {o.horizon_days: o for o in outputs}
    assert by_h[30].result_status == "COMPLETE"
    assert by_h[30].corporate_action_in_window is True
    assert by_h[30].delisted_in_window is False
    assert by_h[30].benchmark_id == "^NSEI"
    assert by_h[30].sector_benchmark_id == "NIFTY_FIN_SERVICE.NS"
    assert by_h[30].market_car is not None and by_h[30].market_bhar is not None
    assert not math.isclose(by_h[30].market_car, by_h[30].market_bhar, abs_tol=1e-4)

