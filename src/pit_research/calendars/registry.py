from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import lru_cache
from importlib.metadata import PackageNotFoundError, version
from typing import Any
from uuid import UUID, uuid5
from zoneinfo import ZoneInfo

import exchange_calendars as xcals
import pandas as pd
from sqlalchemy import and_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import CalendarOverride, ExchangeCalendar
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc

CALENDAR_NAMESPACE = UUID("3b9f1d2e-7c4a-4b88-9a11-5e6f7a8b9c01")

EXCHANGE_ALIASES: dict[str, str] = {
    "NYSE": "XNYS",
    "XNYS": "XNYS",
    "NASDAQ": "XNAS",
    "XNAS": "XNAS",
    "NSE": "XNSE",
    "XNSE": "XNSE",
    "BSE": "XBOM",
    "XBOM": "XBOM",
}

EXCHANGE_TO_XCAL: dict[str, str] = {
    "XNYS": "XNYS",
    "XNAS": "XNAS",
    "XNSE": "XBOM",
    "XBOM": "XBOM",
}

PRE_POST_OFFSETS: dict[str, tuple[time, time]] = {
    "XNYS": (time(4, 0), time(20, 0)),
    "XNAS": (time(4, 0), time(20, 0)),
    "XNSE": (time(9, 0), time(16, 0)),
    "XBOM": (time(9, 0), time(16, 0)),
}


def normalize_exchange(exchange: str) -> str:
    key = exchange.strip().upper()
    if key not in EXCHANGE_ALIASES:
        raise ValueError(f"Unsupported exchange: {exchange}")
    return EXCHANGE_ALIASES[key]


def get_calendar_version(override_suffix: str | None = None) -> str:
    try:
        base = f"exchange_calendars=={version('exchange-calendars')}"
    except PackageNotFoundError:
        base = "exchange_calendars==unknown"
    return f"{base}+{override_suffix}" if override_suffix else base


def deterministic_session_id(exchange: str, session_date: date, session_type: str) -> UUID:
    return uuid5(CALENDAR_NAMESPACE, f"session:{exchange}:{session_date.isoformat()}:{session_type}")


@dataclass(frozen=True, slots=True)
class CalendarSessionRecord:
    session_id: UUID
    exchange: str
    session_date: date
    timezone: str
    session_type: str
    market_open_local: datetime | None
    market_close_local: datetime | None
    pre_market_open_utc: datetime | None
    session_open_utc: datetime
    session_close_utc: datetime
    post_market_close_utc: datetime | None
    is_trading_day: bool
    is_half_day: bool
    calendar_source: str
    calendar_version: str
    last_verified_at: datetime
    notes: str | None = None


@dataclass(frozen=True, slots=True)
class OverrideRecord:
    exchange: str
    session_date: date
    override_action: str
    session_open_utc: datetime | None
    session_close_utc: datetime | None
    reason: str


@lru_cache(maxsize=8)
def _get_xcal(xcal_code: str) -> Any:
    return xcals.get_calendar(xcal_code)


def _local_wall_to_utc(day: date, wall_time: time, tz_name: str) -> datetime:
    return datetime.combine(day, wall_time, tzinfo=ZoneInfo(tz_name)).astimezone(UTC)


def _utc_to_local_wall(dt_utc: datetime, tz_name: str) -> datetime:
    return dt_utc.astimezone(ZoneInfo(tz_name)).replace(tzinfo=None)


class ExchangeCalendarService:
    def get_calendar_bounds(self, exchange: str) -> tuple[date, date]:
        canon = normalize_exchange(exchange)
        cal = _get_xcal(EXCHANGE_TO_XCAL[canon])
        return cal.first_session.date(), cal.last_session.date()

    def build_sessions(
        self,
        exchange: str,
        start_date: date,
        end_date: date,
        overrides: list[OverrideRecord] | None = None,
        calendar_version: str | None = None,
    ) -> list[CalendarSessionRecord]:
        canon = normalize_exchange(exchange)
        if end_date < start_date:
            raise ValueError("end_date must be >= start_date")

        xcal_code = EXCHANGE_TO_XCAL[canon]
        cal = _get_xcal(xcal_code)
        tz_name = ALLOWED_EXCHANGE_TIMEZONES[canon]
        pre_time, post_time = PRE_POST_OFFSETS[canon]
        source_label = f"exchange_calendars:{xcal_code}"
        ver = calendar_version or get_calendar_version("overrides" if overrides else None)
        verified_at = datetime.now(UTC)

        first_cal_date = cal.first_session.date()
        last_cal_date = cal.last_session.date()
        if start_date < first_cal_date or end_date > last_cal_date:
            raise ValueError(
                f"Requested range [{start_date}, {end_date}] outside {xcal_code} bounds "
                f"[{first_cal_date}, {last_cal_date}]."
            )

        schedule = cal.schedule.loc[pd.Timestamp(start_date) : pd.Timestamp(end_date)]
        early_close_dates = {ts.date() for ts in cal.early_closes}
        override_map = {(normalize_exchange(o.exchange), o.session_date): o for o in (overrides or [])}

        records: list[CalendarSessionRecord] = []
        cursor = start_date
        while cursor <= end_date:
            ov = override_map.get((canon, cursor))
            ts_key = pd.Timestamp(cursor)
            if ov is not None:
                if ov.override_action == "CLOSE_SESSION":
                    midnight_utc = _local_wall_to_utc(cursor, time(0, 0), tz_name)
                    records.append(
                        CalendarSessionRecord(
                            session_id=deterministic_session_id(canon, cursor, "HOLIDAY"),
                            exchange=canon,
                            session_date=cursor,
                            timezone=tz_name,
                            session_type="HOLIDAY",
                            market_open_local=None,
                            market_close_local=None,
                            pre_market_open_utc=None,
                            session_open_utc=midnight_utc,
                            session_close_utc=midnight_utc,
                            post_market_close_utc=None,
                            is_trading_day=False,
                            is_half_day=False,
                            calendar_source=f"{source_label}+override",
                            calendar_version=ver,
                            last_verified_at=verified_at,
                            notes=ov.reason,
                        )
                    )
                else:
                    if ov.session_open_utc is None or ov.session_close_utc is None:
                        raise ValueError(f"Override {ov.override_action} requires open/close UTC timestamps.")
                    open_utc = ensure_utc(ov.session_open_utc)
                    close_utc = ensure_utc(ov.session_close_utc)
                    if close_utc <= open_utc:
                        raise ValueError("Override session_close_utc must exceed session_open_utc.")
                    s_type = "HALF_DAY" if ov.override_action == "MODIFY_HOURS" else "SPECIAL"
                    records.append(
                        CalendarSessionRecord(
                            session_id=deterministic_session_id(canon, cursor, s_type),
                            exchange=canon,
                            session_date=cursor,
                            timezone=tz_name,
                            session_type=s_type,
                            market_open_local=_utc_to_local_wall(open_utc, tz_name),
                            market_close_local=_utc_to_local_wall(close_utc, tz_name),
                            pre_market_open_utc=open_utc,
                            session_open_utc=open_utc,
                            session_close_utc=close_utc,
                            post_market_close_utc=close_utc,
                            is_trading_day=True,
                            is_half_day=ov.override_action == "MODIFY_HOURS",
                            calendar_source=f"{source_label}+override",
                            calendar_version=ver,
                            last_verified_at=verified_at,
                            notes=ov.reason,
                        )
                    )
            elif ts_key in schedule.index:
                row = schedule.loc[ts_key]
                open_utc = row["open"].to_pydatetime().astimezone(UTC)
                close_utc = row["close"].to_pydatetime().astimezone(UTC)
                is_half = cursor in early_close_dates
                s_type = "HALF_DAY" if is_half else "REGULAR"
                records.append(
                    CalendarSessionRecord(
                        session_id=deterministic_session_id(canon, cursor, s_type),
                        exchange=canon,
                        session_date=cursor,
                        timezone=tz_name,
                        session_type=s_type,
                        market_open_local=_utc_to_local_wall(open_utc, tz_name),
                        market_close_local=_utc_to_local_wall(close_utc, tz_name),
                        pre_market_open_utc=_local_wall_to_utc(cursor, pre_time, tz_name),
                        session_open_utc=open_utc,
                        session_close_utc=close_utc,
                        post_market_close_utc=_local_wall_to_utc(cursor, post_time, tz_name),
                        is_trading_day=True,
                        is_half_day=is_half,
                        calendar_source=source_label,
                        calendar_version=ver,
                        last_verified_at=verified_at,
                        notes=None,
                    )
                )
            else:
                midnight_utc = _local_wall_to_utc(cursor, time(0, 0), tz_name)
                records.append(
                    CalendarSessionRecord(
                        session_id=deterministic_session_id(canon, cursor, "HOLIDAY"),
                        exchange=canon,
                        session_date=cursor,
                        timezone=tz_name,
                        session_type="HOLIDAY",
                        market_open_local=None,
                        market_close_local=None,
                        pre_market_open_utc=None,
                        session_open_utc=midnight_utc,
                        session_close_utc=midnight_utc,
                        post_market_close_utc=None,
                        is_trading_day=False,
                        is_half_day=False,
                        calendar_source=source_label,
                        calendar_version=ver,
                        last_verified_at=verified_at,
                        notes="Weekend or exchange holiday",
                    )
                )
            cursor += timedelta(days=1)
        return records

    def sync_to_db(
        self,
        session: Session,
        exchange: str,
        start_date: date,
        end_date: date,
        calendar_version: str | None = None,
    ) -> int:
        canon = normalize_exchange(exchange)
        ov_rows = session.execute(
            select(CalendarOverride).where(
                and_(
                    CalendarOverride.exchange == canon,
                    CalendarOverride.session_date >= start_date,
                    CalendarOverride.session_date <= end_date,
                )
            )
        ).scalars()
        overrides = [
            OverrideRecord(
                exchange=ov.exchange,
                session_date=ov.session_date,
                override_action=ov.override_action,
                session_open_utc=ov.session_open_utc,
                session_close_utc=ov.session_close_utc,
                reason=ov.reason,
            )
            for ov in ov_rows
        ]
        records = self.build_sessions(
            canon, start_date, end_date, overrides=overrides, calendar_version=calendar_version
        )
        if not records:
            return 0
        payload = [
            {
                "session_id": r.session_id,
                "exchange": r.exchange,
                "session_date": r.session_date,
                "timezone": r.timezone,
                "session_type": r.session_type,
                "market_open_local": r.market_open_local,
                "market_close_local": r.market_close_local,
                "pre_market_open_utc": r.pre_market_open_utc,
                "session_open_utc": r.session_open_utc,
                "session_close_utc": r.session_close_utc,
                "post_market_close_utc": r.post_market_close_utc,
                "is_trading_day": r.is_trading_day,
                "is_half_day": r.is_half_day,
                "calendar_source": r.calendar_source,
                "calendar_version": r.calendar_version,
                "last_verified_at": r.last_verified_at,
                "notes": r.notes,
            }
            for r in records
        ]
        for offset in range(0, len(payload), 500):
            chunk = payload[offset : offset + 500]
            base_stmt = mysql_insert(ExchangeCalendar).values(chunk)
            stmt = base_stmt.on_duplicate_key_update(
                timezone=base_stmt.inserted.timezone,
                market_open_local=base_stmt.inserted.market_open_local,
                market_close_local=base_stmt.inserted.market_close_local,
                pre_market_open_utc=base_stmt.inserted.pre_market_open_utc,
                session_open_utc=base_stmt.inserted.session_open_utc,
                session_close_utc=base_stmt.inserted.session_close_utc,
                post_market_close_utc=base_stmt.inserted.post_market_close_utc,
                is_trading_day=base_stmt.inserted.is_trading_day,
                is_half_day=base_stmt.inserted.is_half_day,
                calendar_source=base_stmt.inserted.calendar_source,
                calendar_version=base_stmt.inserted.calendar_version,
                last_verified_at=base_stmt.inserted.last_verified_at,
                notes=base_stmt.inserted.notes,
            )
            session.execute(stmt)
        return len(records)
