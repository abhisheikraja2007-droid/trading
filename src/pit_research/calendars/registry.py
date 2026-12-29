from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from typing import Any
from zoneinfo import ZoneInfo

import exchange_calendars as xcals
import pandas as pd
from sqlalchemy import and_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import CalendarOverride, ExchangeSession
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc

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


@dataclass(frozen=True, slots=True)
class CalendarSessionRecord:
    exchange: str
    session_date: date
    timezone: str
    pre_market_open_utc: datetime | None
    session_open_utc: datetime | None
    session_close_utc: datetime | None
    post_market_close_utc: datetime | None
    is_trading_day: bool
    is_half_day: bool
    session_type: str
    source_provider: str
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
    return datetime.combine(day, wall_time, tzinfo=ZoneInfo(tz_name)).astimezone(ZoneInfo("UTC"))


class ExchangeCalendarService:
    def build_sessions(
        self,
        exchange: str,
        start_date: date,
        end_date: date,
        overrides: list[OverrideRecord] | None = None,
    ) -> list[CalendarSessionRecord]:
        if exchange not in EXCHANGE_TO_XCAL:
            raise ValueError(f"Unsupported exchange: {exchange}")
        if end_date < start_date:
            raise ValueError("end_date must be >= start_date")

        xcal_code = EXCHANGE_TO_XCAL[exchange]
        cal = _get_xcal(xcal_code)
        tz_name = ALLOWED_EXCHANGE_TIMEZONES[exchange]
        pre_time, post_time = PRE_POST_OFFSETS[exchange]
        source_label = f"exchange_calendars:{xcal_code}"

        first_cal_date = cal.first_session.date()
        last_cal_date = cal.last_session.date()
        if start_date < first_cal_date or end_date > last_cal_date:
            raise ValueError(
                f"Requested range [{start_date}, {end_date}] outside {xcal_code} bounds "
                f"[{first_cal_date}, {last_cal_date}]."
            )

        schedule = cal.schedule.loc[pd.Timestamp(start_date) : pd.Timestamp(end_date)]
        early_close_dates = {ts.date() for ts in cal.early_closes}
        override_map = {(o.exchange, o.session_date): o for o in (overrides or [])}

        records: list[CalendarSessionRecord] = []
        cursor = start_date
        while cursor <= end_date:
            ov = override_map.get((exchange, cursor))
            ts_key = pd.Timestamp(cursor)
            if ov is not None:
                if ov.override_action == "CLOSE_SESSION":
                    records.append(
                        CalendarSessionRecord(
                            exchange=exchange,
                            session_date=cursor,
                            timezone=tz_name,
                            pre_market_open_utc=None,
                            session_open_utc=None,
                            session_close_utc=None,
                            post_market_close_utc=None,
                            is_trading_day=False,
                            is_half_day=False,
                            session_type="HOLIDAY",
                            source_provider=f"{source_label}+override",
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
                    records.append(
                        CalendarSessionRecord(
                            exchange=exchange,
                            session_date=cursor,
                            timezone=tz_name,
                            pre_market_open_utc=open_utc,
                            session_open_utc=open_utc,
                            session_close_utc=close_utc,
                            post_market_close_utc=close_utc,
                            is_trading_day=True,
                            is_half_day=ov.override_action == "MODIFY_HOURS",
                            session_type="SPECIAL",
                            source_provider=f"{source_label}+override",
                            notes=ov.reason,
                        )
                    )
            elif ts_key in schedule.index:
                row = schedule.loc[ts_key]
                open_utc = row["open"].to_pydatetime().astimezone(ZoneInfo("UTC"))
                close_utc = row["close"].to_pydatetime().astimezone(ZoneInfo("UTC"))
                is_half = cursor in early_close_dates
                records.append(
                    CalendarSessionRecord(
                        exchange=exchange,
                        session_date=cursor,
                        timezone=tz_name,
                        pre_market_open_utc=_local_wall_to_utc(cursor, pre_time, tz_name),
                        session_open_utc=open_utc,
                        session_close_utc=close_utc,
                        post_market_close_utc=_local_wall_to_utc(cursor, post_time, tz_name),
                        is_trading_day=True,
                        is_half_day=is_half,
                        session_type="HALF_DAY" if is_half else "REGULAR",
                        source_provider=source_label,
                        notes=None,
                    )
                )
            else:
                records.append(
                    CalendarSessionRecord(
                        exchange=exchange,
                        session_date=cursor,
                        timezone=tz_name,
                        pre_market_open_utc=None,
                        session_open_utc=None,
                        session_close_utc=None,
                        post_market_close_utc=None,
                        is_trading_day=False,
                        is_half_day=False,
                        session_type="HOLIDAY",
                        source_provider=source_label,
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
    ) -> int:
        ov_rows = session.execute(
            select(CalendarOverride).where(
                and_(
                    CalendarOverride.exchange == exchange,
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
        records = self.build_sessions(exchange, start_date, end_date, overrides=overrides)
        if not records:
            return 0
        payload = [
            {
                "exchange": r.exchange,
                "session_date": r.session_date,
                "timezone": r.timezone,
                "pre_market_open_utc": r.pre_market_open_utc,
                "session_open_utc": r.session_open_utc,
                "session_close_utc": r.session_close_utc,
                "post_market_close_utc": r.post_market_close_utc,
                "is_trading_day": r.is_trading_day,
                "is_half_day": r.is_half_day,
                "session_type": r.session_type,
                "source_provider": r.source_provider,
                "notes": r.notes,
            }
            for r in records
        ]
        for offset in range(0, len(payload), 500):
            chunk = payload[offset : offset + 500]
            base_stmt = mysql_insert(ExchangeSession).values(chunk)
            stmt = base_stmt.on_duplicate_key_update(
                timezone=base_stmt.inserted.timezone,
                pre_market_open_utc=base_stmt.inserted.pre_market_open_utc,
                session_open_utc=base_stmt.inserted.session_open_utc,
                session_close_utc=base_stmt.inserted.session_close_utc,
                post_market_close_utc=base_stmt.inserted.post_market_close_utc,
                is_trading_day=base_stmt.inserted.is_trading_day,
                is_half_day=base_stmt.inserted.is_half_day,
                session_type=base_stmt.inserted.session_type,
                source_provider=base_stmt.inserted.source_provider,
                notes=base_stmt.inserted.notes,
            )
            session.execute(stmt)
        return len(records)
