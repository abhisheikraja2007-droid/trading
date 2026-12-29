from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pit_research.calendars.registry import (
    CalendarSessionRecord,
    ExchangeCalendarService,
    normalize_exchange,
)
from pit_research.db.models import ExchangeCalendar, ExecutionMappingAudit
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc


@dataclass(frozen=True, slots=True)
class ExecutionMapping:
    session_id: UUID
    exchange: str
    published_at_utc: datetime
    next_exec_session_date: date
    next_exec_session_open_utc: datetime
    next_exec_session_close_utc: datetime
    session_type: str
    release_timing: str
    calendar_source: str
    calendar_version: str


def _classify_release_timing(
    published_at_utc: datetime,
    sessions: Sequence[CalendarSessionRecord],
    tz_name: str,
) -> str:
    local_date = published_at_utc.astimezone(ZoneInfo(tz_name)).date()
    for s in sessions:
        if s.session_date == local_date:
            if not s.is_trading_day:
                return "NON_TRADING_DAY"
            if published_at_utc < s.session_open_utc:
                return "PRE_MARKET"
            if published_at_utc == s.session_open_utc:
                return "EXACT_OPEN"
            if published_at_utc <= s.session_close_utc:
                return "INTRA_SESSION"
            return "POST_MARKET"
    return "NON_TRADING_DAY"


def map_from_sessions(
    exchange: str,
    published_at_utc: datetime,
    sessions: Sequence[CalendarSessionRecord],
    strict_after_open: bool = False,
) -> ExecutionMapping:
    pub_utc = ensure_utc(published_at_utc)
    canon = normalize_exchange(exchange)
    tz_name = ALLOWED_EXCHANGE_TIMEZONES[canon]
    ordered = sorted(
        (s for s in sessions if s.exchange == canon and s.is_trading_day),
        key=lambda s: s.session_open_utc,
    )
    for s in ordered:
        open_utc = ensure_utc(s.session_open_utc)
        close_utc = ensure_utc(s.session_close_utc)
        eligible = (open_utc > pub_utc) if strict_after_open else (open_utc >= pub_utc)
        if eligible:
            return ExecutionMapping(
                session_id=s.session_id,
                exchange=canon,
                published_at_utc=pub_utc,
                next_exec_session_date=s.session_date,
                next_exec_session_open_utc=open_utc,
                next_exec_session_close_utc=close_utc,
                session_type=s.session_type,
                release_timing=_classify_release_timing(pub_utc, sessions, tz_name),
                calendar_source=s.calendar_source,
                calendar_version=s.calendar_version,
            )
    raise LookupError(f"No eligible trading session found after {pub_utc.isoformat()} on {canon}.")


def map_to_next_exec_session(
    exchange: str,
    published_at_utc: datetime,
    db_session: Session | None = None,
    calendar_version: str | None = None,
    strict_after_open: bool = False,
) -> ExecutionMapping:
    pub_utc = ensure_utc(published_at_utc)
    canon = normalize_exchange(exchange)
    tz_name = ALLOWED_EXCHANGE_TIMEZONES[canon]
    anchor_date = pub_utc.astimezone(ZoneInfo(tz_name)).date()
    start_date = anchor_date - timedelta(days=1)
    end_date = anchor_date + timedelta(days=21)

    if db_session is not None:
        conds = [
            ExchangeCalendar.exchange == canon,
            ExchangeCalendar.session_date >= start_date,
            ExchangeCalendar.session_date <= end_date,
        ]
        if calendar_version is not None:
            conds.append(ExchangeCalendar.calendar_version == calendar_version)
        rows = (
            db_session.execute(
                select(ExchangeCalendar).where(and_(*conds)).order_by(ExchangeCalendar.session_date.asc())
            )
            .scalars()
            .all()
        )
        if rows:
            min_row_date = min(r.session_date for r in rows)
            max_row_date = max(r.session_date for r in rows)
            if min_row_date <= anchor_date <= max_row_date:
                sessions = [
                    CalendarSessionRecord(
                        session_id=r.session_id,
                        exchange=r.exchange,
                        session_date=r.session_date,
                        timezone=r.timezone,
                        session_type=r.session_type,
                        market_open_local=r.market_open_local,
                        market_close_local=r.market_close_local,
                        pre_market_open_utc=r.pre_market_open_utc,
                        session_open_utc=r.session_open_utc,
                        session_close_utc=r.session_close_utc,
                        post_market_close_utc=r.post_market_close_utc,
                        is_trading_day=r.is_trading_day,
                        is_half_day=r.is_half_day,
                        calendar_source=r.calendar_source,
                        calendar_version=r.calendar_version,
                        last_verified_at=r.last_verified_at,
                        notes=r.notes,
                    )
                    for r in rows
                ]
                try:
                    return map_from_sessions(canon, pub_utc, sessions, strict_after_open=strict_after_open)
                except LookupError:
                    if max_row_date >= end_date:
                        raise

    cal_service = ExchangeCalendarService()
    first_cal_date, last_cal_date = cal_service.get_calendar_bounds(canon)
    if anchor_date < first_cal_date or anchor_date > last_cal_date:
        raise LookupError(
            f"Anchor date {anchor_date} outside {canon} calendar bounds "
            f"[{first_cal_date}, {last_cal_date}]."
        )
    clamped_start = max(start_date, first_cal_date)
    clamped_end = min(end_date, last_cal_date)
    sessions = cal_service.build_sessions(canon, clamped_start, clamped_end, calendar_version=calendar_version)
    return map_from_sessions(canon, pub_utc, sessions, strict_after_open=strict_after_open)


def map_to_next_exec_session_open_utc(
    published_at_utc: datetime,
    exchange: str,
    db_session: Session | None = None,
    calendar_version: str | None = None,
    strict_after_open: bool = False,
) -> datetime:
    mapping = map_to_next_exec_session(
        exchange=exchange,
        published_at_utc=published_at_utc,
        db_session=db_session,
        calendar_version=calendar_version,
        strict_after_open=strict_after_open,
    )
    return mapping.next_exec_session_open_utc


def persist_execution_mapping(
    db_session: Session,
    mapping: ExecutionMapping,
    filing_id: UUID | None = None,
) -> UUID:
    mapping_id = uuid4()
    db_session.add(
        ExecutionMappingAudit(
            mapping_id=mapping_id,
            filing_id=filing_id,
            exchange=mapping.exchange,
            published_at_utc=mapping.published_at_utc,
            next_exec_session_open_utc=mapping.next_exec_session_open_utc,
            next_exec_session_date=mapping.next_exec_session_date,
            calendar_session_id=mapping.session_id,
            calendar_source=mapping.calendar_source,
            calendar_version=mapping.calendar_version,
            mapped_at_utc=datetime.now(UTC),
        )
    )
    return mapping_id


def add_trading_days(
    exchange: str,
    anchor_date: date,
    offset: int,
    sessions: Sequence[CalendarSessionRecord] | None = None,
) -> date:
    canon = normalize_exchange(exchange)
    if sessions is None:
        cal_service = ExchangeCalendarService()
        span_days = abs(offset) * 2 + 45
        sessions = cal_service.build_sessions(
            canon,
            anchor_date - timedelta(days=span_days),
            anchor_date + timedelta(days=span_days),
        )
    trading_dates = sorted({s.session_date for s in sessions if s.exchange == canon and s.is_trading_day})
    if anchor_date not in trading_dates:
        raise ValueError(f"Anchor date {anchor_date} is not a trading day on {canon}.")
    idx = trading_dates.index(anchor_date)
    target_idx = idx + offset
    if target_idx < 0 or target_idx >= len(trading_dates):
        raise IndexError(f"Trading day offset {offset} from {anchor_date} is out of calendar bounds.")
    return trading_dates[target_idx]
