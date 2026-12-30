from datetime import UTC, datetime
from zoneinfo import ZoneInfo

OPEN_ENDED_VALID_TO = datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)

ALLOWED_EXCHANGE_TIMEZONES: dict[str, str] = {
    "XNYS": "America/New_York",
    "XNAS": "America/New_York",
    "XNSE": "Asia/Kolkata",
    "XBOM": "Asia/Kolkata",
}


def ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Naive datetime is forbidden; provide a timezone-aware datetime.")
    return dt.astimezone(UTC)


def normalize_to_utc(dt: datetime, source_timezone: str) -> datetime:
    tz = ZoneInfo(source_timezone)
    localized = dt.replace(tzinfo=tz) if dt.tzinfo is None or dt.utcoffset() is None else dt.astimezone(tz)
    return localized.astimezone(UTC)


def is_valid_at(valid_from: datetime, valid_to: datetime | None, query_ts: datetime) -> bool:
    vf = ensure_utc(valid_from)
    q = ensure_utc(query_ts)
    if q < vf:
        return False
    if valid_to is None:
        return True
    vt = ensure_utc(valid_to)
    return q < vt


def validate_half_open_interval(valid_from: datetime, valid_to: datetime | None) -> tuple[datetime, datetime | None]:
    vf = ensure_utc(valid_from)
    if valid_to is None:
        return vf, None
    vt = ensure_utc(valid_to)
    if vt <= vf:
        raise ValueError(
            f"Invalid half-open interval [{vf.isoformat()}, {vt.isoformat()}): valid_to must exceed valid_from."
        )
    return vf, vt
