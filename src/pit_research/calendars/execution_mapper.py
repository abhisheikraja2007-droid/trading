from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from pit_research.calendars.registry import CalendarSessionRecord, ExchangeCalendarService
from pit_research.db.models import ExchangeSession
from pit_research.db.temporal import ALLOWED_EXCHANGE_TIMEZONES, ensure_utc


@dataclass(frozen=True, slots=True)
class ExecutionMapping:
    exchange: str
    published_at_utc: datetime
    next_exec_session_date: date
    next_exec_session_open_utc: datetime
    next_exec_session_close_utc: datetime
    session_type: str
    release_timing: str


def _classify_release_timing(
    published_at_utc: datetime,
    sessions: Sequence[CalendarSessionRecord],
    tz_name: str,
) -> str:
    local_date = published_at_utc.astimezone(ZoneInfo(tz_name)).date()
    for s in sessions:
        if s.session_date == local_date:
            if not s.is_trading_day or s.session_open_utc is None or s.session_close_utc is None:
                return "NON_TRADING_DAY"
            if published_at_utc < s.session_open_utc:
                return "PRE_MARKET"
            if published_at_utc <= s.session_close_utc:
                return "INTRA_SESSION"
            return "POST_MARKET"
    return "NON_TRADING_DAY"


def map_from_sessions(
    exchange: str,
    published_at_utc: datetime,
    sessions: Sequence[CalendarSessionRecord],
    min_lead_seconds: int = 0,
) -> ExecutionMapping:
    pub_utc = ensure_utc(published_at_utc)
    if exchange not in ALLOWED_EXCHANGE_TIMEZONES:
        raise ValueError(f"Unsupported exchange: {exchange}")
    if min_lead_seconds < 0:
        raise ValueError("min_lead_seconds must be non-negative")

    tz_name = ALLOWED_EXCHANGE_TIMEZONES[exchange]
    cutoff = pub_utc + timedelta(seconds=min_lead_seconds)
    ordered = sorted(
        (s for s in sessions if s.exchange == exchange and s.is_trading_day and s.session_open_utc is not None),
        key=lambda s: s.session_open_utc,  # type: ignore[arg-type, return-value]
    )
    for s in ordered:
        assert s.session_open_utc is not None
        assert s.session_close_utc is not None
        open_utc = ensure_utc(s.session_open_utc)
        close_utc = ensure_utc(s.session_close_utc)
        if open_utc > cutoff:
            return ExecutionMapping(
                exchange=exchange,
                published_at_utc=pub_utc,
                next_exec_session_date=s.session_date,
                next_exec_session_open_utc=open_utc,
                next_exec_session_close_utc=close_utc,
                session_type=s.session_type,
                release_timing=_classify_release_timing(pub_utc, sessions, tz_name),
            )
    raise LookupError(f"No eligible trading session found after {pub_utc.isoformat()} on {exchange}.")


def map_to_next_exec_session(
    exchange: str,
    published_at_utc: datetime,
    db_session: Session | None = None,
    min_lead_seconds: int = 0,
) -> ExecutionMapping:
    pub_utc = ensure_utc(published_at_utc)
    tz_name = ALLOWED_EXCHANGE_TIMEZONES[exchange]
    anchor_date = pub_utc.astimezone(ZoneInfo(tz_name)).date()
    start_date = anchor_date - timedelta(days=1)
    end_date = anchor_date + timedelta(days=21)

    if db_session is not None:
        rows = (
            db_session.execute(
                select(ExchangeSession)
                .where(
                    and_(
                        ExchangeSession.exchange == exchange,
                        ExchangeSession.session_date >= start_date,
                        ExchangeSession.session_date <= end_date,
                    )
                )
                .order_by(ExchangeSession.session_date.asc())
            )
            .scalars()
            .all()
        )
        if rows:
            sessions = [
                CalendarSessionRecord(
                    exchange=r.exchange,
                    session_date=r.session_date,
                    timezone=r.timezone,
                    pre_market_open_utc=r.pre_market_open_utc,
                    session_open_utc=r.session_open_utc,
                    session_close_utc=r.session_close_utc,
                    post_market_close_utc=r.post_market_close_utc,
                    is_trading_day=r.is_trading_day,
                    is_half_day=r.is_half_day,
                    session_type=r.session_type,
                    source_provider=r.source_provider,
                    notes=r.notes,
                )
                for r in rows
            ]
            return map_from_sessions(exchange, pub_utc, sessions, min_lead_seconds=min_lead_seconds)

    cal_service = ExchangeCalendarService()
    sessions = cal_service.build_sessions(exchange, start_date, end_date)
    return map_from_sessions(exchange, pub_utc, sessions, min_lead_seconds=min_lead_seconds)


def add_trading_days(
    exchange: str,
    anchor_date: date,
    offset: int,
    sessions: Sequence[CalendarSessionRecord] | None = None,
) -> date:
    if sessions is None:
        cal_service = ExchangeCalendarService()
        span_days = abs(offset) * 2 + 45
        sessions = cal_service.build_sessions(
            exchange,
            anchor_date - timedelta(days=span_days),
            anchor_date + timedelta(days=span_days),
        )
    trading_dates = sorted(s.session_date for s in sessions if s.exchange == exchange and s.is_trading_day)
    if anchor_date not in trading_dates:
        raise ValueError(f"Anchor date {anchor_date} is not a trading day on {exchange}.")
    idx = trading_dates.index(anchor_date)
    target_idx = idx + offset
    if target_idx < 0 or target_idx >= len(trading_dates):
        raise IndexError(f"Trading day offset {offset} from {anchor_date} is out of calendar bounds.")
    return trading_dates[target_idx]
