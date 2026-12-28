from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import pytest

from pit_research.calendars import (
    ExchangeCalendarService,
    OverrideRecord,
    add_trading_days,
    map_to_next_exec_session,
)
from pit_research.calendars.execution_mapper import map_from_sessions


def test_nyse_pre_market_intra_session_and_post_close_mapping() -> None:
    pre = datetime(2025, 1, 15, 8, 15, tzinfo=ZoneInfo("America/New_York")).astimezone(UTC)
    res_pre = map_to_next_exec_session("XNYS", pre)
    assert res_pre.next_exec_session_date == date(2025, 1, 15)
    assert res_pre.next_exec_session_open_utc == datetime(2025, 1, 15, 14, 30, tzinfo=UTC)
    assert res_pre.release_timing == "PRE_MARKET"

    exact_open = datetime(2025, 1, 15, 9, 30, tzinfo=ZoneInfo("America/New_York")).astimezone(UTC)
    res_open = map_to_next_exec_session("XNYS", exact_open)
    assert res_open.next_exec_session_date == date(2025, 1, 16)
    assert res_open.release_timing == "INTRA_SESSION"

    post = datetime(2025, 1, 15, 16, 5, tzinfo=ZoneInfo("America/New_York")).astimezone(UTC)
    res_post = map_to_next_exec_session("XNYS", post)
    assert res_post.next_exec_session_date == date(2025, 1, 16)
    assert res_post.release_timing == "POST_MARKET"


def test_nyse_dst_transition_and_holiday_mapping() -> None:
    friday_after_close_before_mlk = datetime(2025, 1, 17, 17, 0, tzinfo=ZoneInfo("America/New_York")).astimezone(UTC)
    res = map_to_next_exec_session("XNYS", friday_after_close_before_mlk)
    assert res.next_exec_session_date == date(2025, 1, 21)
    assert res.next_exec_session_open_utc == datetime(2025, 1, 21, 14, 30, tzinfo=UTC)

    summer_pre = datetime(2025, 7, 3, 8, 0, tzinfo=ZoneInfo("America/New_York")).astimezone(UTC)
    res_half = map_to_next_exec_session("XNYS", summer_pre)
    assert res_half.next_exec_session_date == date(2025, 7, 3)
    assert res_half.next_exec_session_open_utc == datetime(2025, 7, 3, 13, 30, tzinfo=UTC)
    assert res_half.session_type == "HALF_DAY"


def test_indian_market_nse_bse_mapping_and_override() -> None:
    ist = ZoneInfo("Asia/Kolkata")
    pre_nse = datetime(2025, 2, 3, 8, 45, tzinfo=ist).astimezone(UTC)
    res = map_to_next_exec_session("XNSE", pre_nse)
    assert res.next_exec_session_date == date(2025, 2, 3)
    assert res.next_exec_session_open_utc == datetime(2025, 2, 3, 3, 45, tzinfo=UTC)
    assert res.release_timing == "PRE_MARKET"

    post_nse = datetime(2025, 2, 3, 15, 35, tzinfo=ist).astimezone(UTC)
    res_post = map_to_next_exec_session("XNSE", post_nse)
    assert res_post.next_exec_session_date == date(2025, 2, 4)
    assert res_post.release_timing == "POST_MARKET"

    cal = ExchangeCalendarService()
    special_open = datetime(2025, 10, 21, 13, 15, tzinfo=UTC)
    special_close = datetime(2025, 10, 21, 14, 15, tzinfo=UTC)
    sessions = cal.build_sessions(
        "XNSE",
        date(2025, 10, 19),
        date(2025, 10, 25),
        overrides=[
            OverrideRecord(
                exchange="XNSE",
                session_date=date(2025, 10, 21),
                override_action="ADD_SPECIAL_SESSION",
                session_open_utc=special_open,
                session_close_utc=special_close,
                reason="Diwali Muhurat Trading",
            )
        ],
    )
    mapped = map_from_sessions("XNSE", datetime(2025, 10, 21, 12, 0, tzinfo=UTC), sessions)
    assert mapped.next_exec_session_date == date(2025, 10, 21)
    assert mapped.session_type == "SPECIAL"
    assert mapped.next_exec_session_open_utc == special_open


def test_add_trading_days_skips_weekends_and_holidays() -> None:
    next_day = add_trading_days("XNYS", date(2025, 1, 17), 1)
    assert next_day == date(2025, 1, 21)
    prev_day = add_trading_days("XNYS", date(2025, 1, 21), -1)
    assert prev_day == date(2025, 1, 17)

    with pytest.raises(ValueError, match="not a trading day"):
        add_trading_days("XNYS", date(2025, 1, 20), 1)
