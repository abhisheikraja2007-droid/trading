import os
from datetime import date
from pathlib import Path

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
from pit_research.db.repositories import upsert_filing
from pit_research.ingestion import RawPayloadStore, SecEdgarWorker
from pit_research.universe import seed_live_universe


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
def test_exchange_calendar_persistence_determinism_and_version_auditability(
    cal_db_session: Session,
    tmp_path: Path,
) -> None:
    cal = ExchangeCalendarService()
    v1 = "exchange_calendars==v1-audit"
    v2 = "exchange_calendars==v2-audit"

    synced_v1 = cal.sync_to_db(cal_db_session, "XNAS", date(2025, 1, 1), date(2026, 12, 31), calendar_version=v1)
    assert synced_v1 >= 700
    cal_db_session.commit()

    seed_live_universe(cal_db_session, raw_payload_dir=tmp_path)
    cal_db_session.commit()

    aapl = cal_db_session.execute(select(Entity).where(Entity.cik == "0000320193")).scalar_one()
    edgar = SecEdgarWorker(user_agent=get_settings().sec_user_agent, payload_store=RawPayloadStore(tmp_path))
    filings, _ = edgar.fetch_company_filings(aapl.entity_id, "0000320193", "XNAS", since_date=date(2025, 1, 1))
    assert len(filings) >= 1

    real_filing = filings[0]
    m1 = map_to_next_exec_session("XNAS", real_filing.published_at_utc, db_session=cal_db_session, calendar_version=v1)
    m2 = map_to_next_exec_session("XNAS", real_filing.published_at_utc, db_session=cal_db_session, calendar_version=v1)
    assert m1.next_exec_session_open_utc == m2.next_exec_session_open_utc
    assert m1.calendar_version == v1

    filing_payload = real_filing.model_dump()
    filing_payload["next_exec_session_open_utc"] = m1.next_exec_session_open_utc
    filing_payload["next_exec_session_date"] = m1.next_exec_session_date
    filing_payload["calendar_version"] = m1.calendar_version
    filing_payload["calendar_session_id"] = m1.session_id
    fid = upsert_filing(cal_db_session, filing_payload)
    cal_db_session.flush()

    map_id = persist_execution_mapping(cal_db_session, m1, filing_id=fid)
    cal_db_session.flush()

    # Updating calendar to v2 must NOT rewrite historical filing or audit mappings
    cal.sync_to_db(cal_db_session, "XNAS", date(2025, 1, 1), date(2026, 12, 31), calendar_version=v2)
    cal_db_session.flush()

    persisted_filing = cal_db_session.execute(select(Filing).where(Filing.filing_id == fid)).scalar_one()
    persisted_audit = cal_db_session.execute(
        select(ExecutionMappingAudit).where(ExecutionMappingAudit.mapping_id == map_id)
    ).scalar_one()
    assert persisted_filing.calendar_version == v1
    assert persisted_audit.calendar_version == v1
    assert (
        map_to_next_exec_session_open_utc(
            real_filing.published_at_utc, "XNAS", db_session=cal_db_session, calendar_version=v2
        )
        == m1.next_exec_session_open_utc
    )
    assert (
        cal_db_session.execute(
            select(ExchangeCalendar).where(
                ExchangeCalendar.exchange == "XNAS",
                ExchangeCalendar.session_date == date(2025, 1, 9),
            )
        )
        .scalar_one()
        .is_trading_day
        is False
    )
    cal_db_session.rollback()
