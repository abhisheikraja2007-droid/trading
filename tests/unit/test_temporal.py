from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from pit_research.db.temporal import (
    ensure_utc,
    is_valid_at,
    normalize_to_utc,
    validate_half_open_interval,
)


def test_ensure_utc_rejects_naive() -> None:
    with pytest.raises(ValueError, match="Naive datetime"):
        ensure_utc(datetime(2025, 1, 15, 9, 30))


def test_normalize_to_utc_ny_and_kolkata() -> None:
    ny_winter = normalize_to_utc(datetime(2025, 1, 15, 9, 30), "America/New_York")
    assert ny_winter == datetime(2025, 1, 15, 14, 30, tzinfo=UTC)

    ny_summer = normalize_to_utc(datetime(2025, 7, 15, 9, 30), "America/New_York")
    assert ny_summer == datetime(2025, 7, 15, 13, 30, tzinfo=UTC)

    ist = normalize_to_utc(datetime(2025, 1, 15, 9, 15), "Asia/Kolkata")
    assert ist == datetime(2025, 1, 15, 3, 45, tzinfo=UTC)

    aware_ist = datetime(2025, 1, 15, 15, 30, tzinfo=ZoneInfo("Asia/Kolkata"))
    assert ensure_utc(aware_ist) == datetime(2025, 1, 15, 10, 0, tzinfo=UTC)


def test_half_open_interval_semantics() -> None:
    start = datetime(2020, 1, 1, 0, 0, tzinfo=UTC)
    end = datetime(2023, 6, 1, 0, 0, tzinfo=UTC)

    assert is_valid_at(start, end, start) is True
    assert is_valid_at(start, end, datetime(2021, 5, 1, tzinfo=UTC)) is True
    assert is_valid_at(start, end, end) is False
    assert is_valid_at(start, end, datetime(2019, 12, 31, 23, 59, tzinfo=UTC)) is False
    assert is_valid_at(start, None, datetime(2099, 1, 1, tzinfo=UTC)) is True


def test_validate_half_open_interval_rejects_inverted_or_zero_length() -> None:
    t0 = datetime(2024, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="valid_to must exceed valid_from"):
        validate_half_open_interval(t0, t0)
    with pytest.raises(ValueError, match="valid_to must exceed valid_from"):
        validate_half_open_interval(t0, datetime(2023, 12, 31, tzinfo=UTC))
