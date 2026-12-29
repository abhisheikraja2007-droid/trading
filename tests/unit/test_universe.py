from datetime import UTC, datetime
from pathlib import Path

import httpx

from pit_research.config import get_settings
from pit_research.ingestion import RawPayloadStore, TokenBucketRateLimiter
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
