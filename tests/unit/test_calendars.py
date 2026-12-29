from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import pytest

from pit_research.calendars import (
    ExchangeCalendarService,
    OverrideRecord,
    add_trading_days,
    map_from_sessions,
    map_to_next_exec_session,
    map_to_next_exec_session_open_utc,
    normalize_exchange,
)


def test_exchange_aliases_and_naive_datetime_rejection() -> None:
    assert normalize_exchange("NYSE") == "XNYS"
    assert normalize_exchange("NASDAQ") == "XNAS"
    assert normalize_exchange("NSE") == "XNSE"
    assert normalize_exchange("BSE") == "XBOM"

    with pytest.raises(ValueError, match="Naive datetime"):
        map_to_next_exec_session_open_utc(datetime(2025, 1, 15, 9, 30), "NYSE")


def test_us_open_boundary_one_sec_before_exact_open_and_one_sec_after() -> None:
    ny = ZoneInfo("America/New_York")
    expected_same_open = datetime(2025, 1, 15, 9, 30, 0, tzinfo=ny).astimezone(UTC)
    expected_next_open = datetime(2025, 1, 16, 9, 30, 0, tzinfo=ny).astimezone(UTC)

    # 1 second before session open -> same session open
    t_before = datetime(2025, 1, 15, 9, 29, 59, tzinfo=ny).astimezone(UTC)
    res_before = map_to_next_exec_session("NYSE", t_before)
    assert res_before.next_exec_session_open_utc == expected_same_open
    assert res_before.release_timing == "PRE_MARKET"
    assert res_before.next_exec_session_open_utc >= t_before

    # Exact session open -> eligible under >= invariant
    t_exact = datetime(2025, 1, 15, 9, 30, 0, tzinfo=ny).astimezone(UTC)
    res_exact = map_to_next_exec_session("NASDAQ", t_exact)
    assert res_exact.next_exec_session_open_utc == expected_same_open
    assert res_exact.release_timing == "EXACT_OPEN"
    assert res_exact.next_exec_session_open_utc >= t_exact

    # 1 second after session open -> next trading session open
    t_after = datetime(2025, 1, 15, 9, 30, 1, tzinfo=ny).astimezone(UTC)
    res_after = map_to_next_exec_session("NYSE", t_after)
    assert res_after.next_exec_session_open_utc == expected_next_open
    assert res_after.release_timing == "INTRA_SESSION"

    # Regular trading hours, exact close, 1 second after close -> next trading day
    for wall_t, expected_timing in [
        ((12, 0, 0), "INTRA_SESSION"),
        ((16, 0, 0), "INTRA_SESSION"),
        ((16, 0, 1), "POST_MARKET"),
    ]:
        dt = datetime(2025, 1, 15, *wall_t, tzinfo=ny).astimezone(UTC)
        res = map_to_next_exec_session("XNYS", dt)
        assert res.next_exec_session_open_utc == expected_next_open
        assert res.release_timing == expected_timing


def test_india_boundaries_and_utc_to_ist_conversion() -> None:
    ist = ZoneInfo("Asia/Kolkata")
    same_open = datetime(2025, 2, 3, 3, 45, 0, tzinfo=UTC)
    next_open = datetime(2025, 2, 4, 3, 45, 0, tzinfo=UTC)

    assert (
        map_to_next_exec_session_open_utc(datetime(2025, 2, 3, 9, 14, 59, tzinfo=ist).astimezone(UTC), "NSE")
        == same_open
    )
    assert (
        map_to_next_exec_session_open_utc(datetime(2025, 2, 3, 9, 15, 0, tzinfo=ist).astimezone(UTC), "BSE")
        == same_open
    )
    assert (
        map_to_next_exec_session_open_utc(datetime(2025, 2, 3, 9, 15, 1, tzinfo=ist).astimezone(UTC), "NSE")
        == next_open
    )
    assert (
        map_to_next_exec_session_open_utc(datetime(2025, 2, 3, 15, 30, 0, tzinfo=ist).astimezone(UTC), "BSE")
        == next_open
    )
    assert (
        map_to_next_exec_session_open_utc(datetime(2025, 2, 3, 15, 30, 1, tzinfo=ist).astimezone(UTC), "NSE")
        == next_open
    )


def test_weekends_full_holidays_and_half_days() -> None:
    ny = ZoneInfo("America/New_York")
    # Friday after close (Jan 17 2025) + Saturday + Sunday + MLK Holiday (Jan 20) -> Tuesday Jan 21
    tuesday_open = datetime(2025, 1, 21, 14, 30, 0, tzinfo=UTC)
    for dt in [
        datetime(2025, 1, 17, 16, 0, 1, tzinfo=ny).astimezone(UTC),
        datetime(2025, 1, 18, 12, 0, 0, tzinfo=ny).astimezone(UTC),
        datetime(2025, 1, 19, 12, 0, 0, tzinfo=ny).astimezone(UTC),
        datetime(2025, 1, 20, 9, 0, 0, tzinfo=ny).astimezone(UTC),
    ]:
        assert map_to_next_exec_session_open_utc(dt, "XNYS") == tuesday_open

    # US Full Holiday: Jan 9, 2025 (Jimmy Carter National Day of Mourning) & MLK Day (Jan 20)
    jan9_mourning = datetime(2025, 1, 9, 9, 0, 0, tzinfo=ny).astimezone(UTC)
    assert map_to_next_exec_session_open_utc(jan9_mourning, "XNYS") == datetime(2025, 1, 10, 14, 30, 0, tzinfo=UTC)

    # Indian Gandhi Jayanti (Oct 2, 2025 is Thursday holiday)
    ist = ZoneInfo("Asia/Kolkata")
    oct2_holiday = datetime(2025, 10, 2, 9, 0, 0, tzinfo=ist).astimezone(UTC)
    assert map_to_next_exec_session_open_utc(oct2_holiday, "XNSE") == datetime(2025, 10, 3, 3, 45, 0, tzinfo=UTC)

    # US Half-Day: July 3, 2025 closes at 13:00 EDT; July 4 is holiday -> Monday July 7
    half_pre = datetime(2025, 7, 3, 9, 0, 0, tzinfo=ny).astimezone(UTC)
    res_half = map_to_next_exec_session("XNYS", half_pre)
    assert res_half.session_type == "HALF_DAY"
    assert res_half.next_exec_session_date == date(2025, 7, 3)
    assert res_half.next_exec_session_close_utc == datetime(2025, 7, 3, 17, 0, 0, tzinfo=UTC)

    half_intra = datetime(2025, 7, 3, 13, 0, 1, tzinfo=ny).astimezone(UTC)
    assert map_to_next_exec_session_open_utc(half_intra, "XNYS") == datetime(2025, 7, 7, 13, 30, 0, tzinfo=UTC)


def test_us_dst_spring_forward_fall_back_and_edt_est_conversions() -> None:
    ny = ZoneInfo("America/New_York")
    # 2025-03-09 Spring Forward (EST -05:00 -> EDT -04:00)
    fri_est = datetime(2025, 3, 7, 16, 5, 0, tzinfo=ny).astimezone(UTC)
    assert fri_est == datetime(2025, 3, 7, 21, 5, 0, tzinfo=UTC)
    mon_edt_open = map_to_next_exec_session_open_utc(fri_est, "XNYS")
    assert mon_edt_open == datetime(2025, 3, 10, 13, 30, 0, tzinfo=UTC)

    # 2025-11-02 Fall Back (EDT -04:00 -> EST -05:00)
    fri_edt = datetime(2025, 10, 31, 16, 5, 0, tzinfo=ny).astimezone(UTC)
    assert fri_edt == datetime(2025, 10, 31, 20, 5, 0, tzinfo=UTC)
    mon_est_open = map_to_next_exec_session_open_utc(fri_edt, "XNYS")
    assert mon_est_open == datetime(2025, 11, 3, 14, 30, 0, tzinfo=UTC)


def test_special_session_and_cross_market_adr_mapping() -> None:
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
    assert mapped.session_type == "SPECIAL"
    assert mapped.next_exec_session_open_utc == special_open

    # Cross-market ADR announcement at 14:00 UTC (19:30 IST post-close on NSE/BSE, 09:00 EST pre-open on NYSE)
    adr_pub_winter = datetime(2025, 1, 15, 14, 0, 0, tzinfo=UTC)
    assert map_to_next_exec_session_open_utc(adr_pub_winter, "XNSE") == datetime(2025, 1, 16, 3, 45, 0, tzinfo=UTC)
    assert map_to_next_exec_session_open_utc(adr_pub_winter, "XNYS") == datetime(2025, 1, 15, 14, 30, 0, tzinfo=UTC)

    # Determinism across repeated calls with same calendar version
    r1 = map_to_next_exec_session("XNYS", adr_pub_winter, calendar_version="v-test-1")
    r2 = map_to_next_exec_session("XNYS", adr_pub_winter, calendar_version="v-test-1")
    assert r1.next_exec_session_open_utc == r2.next_exec_session_open_utc
    assert r1.calendar_version == r2.calendar_version == "v-test-1"


def test_add_trading_days_skips_weekends_and_holidays() -> None:
    assert add_trading_days("XNYS", date(2025, 1, 17), 1) == date(2025, 1, 21)
    assert add_trading_days("XNYS", date(2025, 1, 21), -1) == date(2025, 1, 17)
    with pytest.raises(ValueError, match="not a trading day"):
        add_trading_days("XNYS", date(2025, 1, 20), 1)
