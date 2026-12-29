from datetime import date
from pathlib import Path
from uuid import uuid4

from pit_research.config import get_settings
from pit_research.ingestion import (
    DataQualityVerifier,
    RawPayloadStore,
    SecEdgarWorker,
    YahooFinancePriceProvider,
)


def test_live_sec_edgar_and_yfinance_ingestion_with_dq(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    eid = uuid4()
    edgar = SecEdgarWorker(user_agent=get_settings().sec_user_agent, payload_store=store)
    filings, res = edgar.fetch_company_filings(eid, "0000320193", "XNAS", since_date=date(2025, 1, 1))
    assert res.status in ("OK", "PARTIAL")
    assert len(filings) >= 1
    assert all(f.next_exec_session_open_utc >= f.published_at_utc for f in filings)
    assert all(Path(f.raw_payload_reference).exists() for f in filings)

    price_provider = YahooFinancePriceProvider(store)
    bars, actions, _issues = price_provider.fetch_daily_history(
        entity_id=eid,
        symbol="AAPL",
        exchange="XNAS",
        currency="USD",
        start_date=date(2020, 8, 1),
        end_date=date(2020, 9, 15),
    )
    assert len(bars) > 20
    assert any(a.action_type == "SPLIT" for a in actions)

    verifier = DataQualityVerifier()
    f_outcomes = verifier.verify_filings_in_memory(filings)
    b_outcomes = verifier.verify_ohlcv_in_memory(bars)
    assert all(o.status == "PASS" for o in f_outcomes)
    assert any(o.check_name == "ohlc_bounds_and_positivity" and o.status == "PASS" for o in b_outcomes)
