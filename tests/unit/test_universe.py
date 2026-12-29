from datetime import UTC, datetime
from pathlib import Path

import httpx

from pit_research.config import get_settings
from pit_research.ingestion import RawPayloadStore, TokenBucketRateLimiter
from pit_research.universe import SANDBOX_48_UNIVERSE_NAME
from pit_research.universe.db_loader import _check_overlaps
from pit_research.universe.definitions import (
    GICS_TO_SPDR_ETF,
    NIFTY50_PRIORITY_SYMBOLS,
    NSE_INDUSTRY_TO_NIFTY_INDEX,
    SP500_PRIORITY_SYMBOLS,
)
from pit_research.universe.live_discovery import DISTRESSED_SPECS
from pit_research.universe.seeder import (
    INDIA_WATCHLIST,
    SEC_SUBMISSIONS_URL,
    US_WATCHLIST,
    _normalize_former_name_intervals,
    _sec_exchange_to_mic,
    fetch_sec_ticker_to_cik_map,
)


def test_live_sec_former_name_normalization_and_ticker_lookup(tmp_path: Path) -> None:
    settings = get_settings()
    store = RawPayloadStore(tmp_path)
    limiter = TokenBucketRateLimiter(settings.sec_rate_limit_rps)
    now = datetime.now(UTC)

    with httpx.Client(
        timeout=settings.http_timeout_seconds,
        headers={"User-Agent": settings.sec_user_agent, "Accept": "application/json"},
    ) as client:
        ticker_map = fetch_sec_ticker_to_cik_map(client, store, limiter)
        assert "AAPL" in ticker_map
        aapl_cik = ticker_map["AAPL"]

        limiter.acquire()
        resp = client.get(SEC_SUBMISSIONS_URL.format(cik10=aapl_cik))
        resp.raise_for_status()
        sub = resp.json()

    intervals = _normalize_former_name_intervals(sub.get("formerNames") or [], str(sub["name"]), now)
    assert len(intervals) >= 2
    for idx in range(len(intervals) - 1):
        _, vf1, vt1 = intervals[idx]
        _, vf2, _ = intervals[idx + 1]
        assert vt1 is not None and vf1 < vt1 <= vf2
    assert intervals[-1][2] is None


def test_watchlists_and_exchange_mapping() -> None:
    assert len(US_WATCHLIST) >= 5
    assert len(INDIA_WATCHLIST) >= 4
    assert _sec_exchange_to_mic("Nasdaq", "XNYS") == "XNAS"
    assert _sec_exchange_to_mic("NYSE", "XNAS") == "XNYS"


def test_sandbox_48_constants_and_overlap_detector() -> None:
    assert SANDBOX_48_UNIVERSE_NAME == "SANDBOX_48_V1"
    assert len(SP500_PRIORITY_SYMBOLS) >= 20
    assert len(NIFTY50_PRIORITY_SYMBOLS) >= 20
    assert len(DISTRESSED_SPECS) == 8
    yesbank_spec = next(s for s in DISTRESSED_SPECS if s.ticker == "YESBANK")
    assert yesbank_spec.remained_listed is True
    assert yesbank_spec.final_status == "RECONSTRUCTED"
    assert "Financials" in GICS_TO_SPDR_ETF
    assert "Information Technology" in NSE_INDUSTRY_TO_NIFTY_INDEX

    t0 = datetime(2020, 1, 1, tzinfo=UTC)
    t1 = datetime(2021, 1, 1, tzinfo=UTC)
    t2 = datetime(2022, 1, 1, tzinfo=UTC)
    t3 = datetime(2023, 1, 1, tzinfo=UTC)
    assert _check_overlaps([(t0, t1), (t1, None)]) == 0
    assert _check_overlaps([(t0, t2), (t1, t3)]) == 1
    assert _check_overlaps([(t0, None), (t2, None)]) == 1

