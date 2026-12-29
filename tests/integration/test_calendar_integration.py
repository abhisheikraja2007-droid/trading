import os
from datetime import UTC, date, datetime
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from pit_research.calendars import (
    ExchangeCalendarService,
    map_to_next_exec_session,
    map_to_next_exec_session_open_utc,
    persist_execution_mapping,
)
from pit_research.config import get_settings
from pit_research.db.engine import create_db_engine
from pit_research.db.models import Entity, ExchangeCalendar, ExecutionMappingAudit, Filing


def _get_live_db_url() -> str | None:
    env_url = os.environ.get("TEST_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if env_url:
        return env_url
    settings = get_settings()
    return settings.test_database_url or settings.database_url


@pytest.fixture(scope="module")
def cal_db_session() -> Session:
    url = _get_live_db_url()
    if not url:
        pytest.skip("TEST_DATABASE_URL or DATABASE_URL not configured.")
    engine = create_db_engine(url)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        pytest.skip(f"MariaDB unreachable: {exc}")
    session = Session(bind=engine)
    yield session
    session.rollback()
    session.close()


@pytest.mark.integration
def test_exchange_calendar_persistence_determinism_and_version_auditability(cal_db_session: Session) -> None:
    cal = ExchangeCalendarService()
    v1 = "exchange_calendars==v1-audit"
    v2 = "exchange_calendars==v2-audit"

    synced_v1 = cal.sync_to_db(cal_db_session, "XNYS", date(2025, 1, 1), date(2025, 1, 31), calendar_version=v1)
    assert synced_v1 == 31

    pub = datetime(2025, 1, 17, 21, 5, 0, tzinfo=UTC)
    m1 = map_to_next_exec_session("XNYS", pub, db_session=cal_db_session, calendar_version=v1)
    m2 = map_to_next_exec_session("XNYS", pub, db_session=cal_db_session, calendar_version=v1)
    assert m1.next_exec_session_open_utc == m2.next_exec_session_open_utc == datetime(2025, 1, 21, 14, 30, tzinfo=UTC)
    assert m1.calendar_version == v1

    # Persist an entity & historical filing mapped under v1
    eid = uuid4()
    cal_db_session.add(
        Entity(
            entity_id=eid,
            entity_type="EQUITY",
            primary_country="US",
            legal_name="Apple Inc.",
            country="US",
            status="ACTIVE",
            cik=f"99{str(eid.int)[:8]}",
            source_provider="sec_edgar",
            source_record_id=f"cal-audit-{eid}",
            raw_payload_ref="https://data.sec.gov/submissions/CIK0000320193.json",
            processing_version="0.1.0",
        )
    )
    fid = uuid4()
    cal_db_session.add(
        Filing(
            filing_id=fid,
            entity_id=eid,
            market="US",
            exchange="XNYS",
            filing_type="8-K",
            source_published_at=pub,
            source_timezone="America/New_York",
            published_at_utc=pub,
            next_exec_session_open_utc=m1.next_exec_session_open_utc,
            next_exec_session_date=m1.next_exec_session_date,
            calendar_version=m1.calendar_version,
            calendar_session_id=m1.session_id,
            source_provider="sec_edgar",
            source_record_id=f"cal-filing-{fid}",
            raw_payload_reference="https://data.sec.gov/submissions/CIK0000320193.json",
            payload_sha256="cal-audit-sha",
            processing_version="0.1.0",
            ingestion_status="VERIFIED",
        )
    )
    cal_db_session.flush()
    map_id = persist_execution_mapping(cal_db_session, m1, filing_id=fid)
    cal_db_session.flush()

    # Updating calendar to v2 must NOT rewrite historical filing or audit mappings
    cal.sync_to_db(cal_db_session, "XNYS", date(2025, 1, 1), date(2025, 1, 31), calendar_version=v2)
    cal_db_session.flush()

    persisted_filing = cal_db_session.execute(select(Filing).where(Filing.filing_id == fid)).scalar_one()
    persisted_audit = cal_db_session.execute(
        select(ExecutionMappingAudit).where(ExecutionMappingAudit.mapping_id == map_id)
    ).scalar_one()
    assert persisted_filing.calendar_version == v1
    assert persisted_audit.calendar_version == v1
    assert map_to_next_exec_session_open_utc(pub, "XNYS", db_session=cal_db_session, calendar_version=v2) == datetime(
        2025, 1, 21, 14, 30, tzinfo=UTC
    )
    assert (
        cal_db_session.execute(
            select(ExchangeCalendar).where(
                ExchangeCalendar.exchange == "XNYS",
                ExchangeCalendar.session_date == date(2025, 1, 20),
            )
        )
        .scalar_one()
        .is_trading_day
        is False
    )
    cal_db_session.rollback()
