from datetime import UTC, datetime

from pit_research.universe.seeder import (
    INDIA_WATCHLIST,
    US_WATCHLIST,
    _normalize_former_name_intervals,
    _sec_exchange_to_mic,
)


def test_normalize_real_sec_former_name_edge_cases() -> None:
    now = datetime(2026, 12, 30, tzinfo=UTC)
    apple_former = [
        {"name": "APPLE INC", "from": "2007-01-10T05:00:00.000Z", "to": "2019-08-05T04:00:00.000Z"},
        {"name": "APPLE COMPUTER INC", "from": "1994-01-26T05:00:00.000Z", "to": "2007-01-04T05:00:00.000Z"},
        {"name": "APPLE COMPUTER INC/ FA", "from": "1997-07-28T04:00:00.000Z", "to": "1997-07-28T04:00:00.000Z"},
    ]
    intervals = _normalize_former_name_intervals(apple_former, "Apple Inc.", now)
    assert len(intervals) == 3
    for idx in range(len(intervals) - 1):
        _, vf1, vt1 = intervals[idx]
        _, vf2, _ = intervals[idx + 1]
        assert vt1 is not None and vf1 < vt1 <= vf2
    assert intervals[-1][0] == "Apple Inc." and intervals[-1][2] is None


def test_watchlists_and_exchange_mapping() -> None:
    assert len(US_WATCHLIST) >= 5
    assert len(INDIA_WATCHLIST) >= 4
    assert _sec_exchange_to_mic("Nasdaq", "XNYS") == "XNAS"
    assert _sec_exchange_to_mic("NYSE", "XNAS") == "XNYS"
