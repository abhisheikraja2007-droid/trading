import os
from datetime import date
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from pit_research.calendars import ExchangeCalendarService
from pit_research.config import get_settings
from pit_research.db.engine import create_db_engine
from pit_research.db.models import Entity, EventStudyResultRecord
from pit_research.db.repositories import upsert_filing, upsert_ohlcv_batch
from pit_research.event_study import CALCULATION_VERSION, HorizonEventStudyService
from pit_research.ingestion import RawPayloadStore, SecEdgarWorker, YahooFinancePriceProvider
from pit_research.universe import seed_live_universe


def _get_test_db_url() -> str | None:
    env_url = os.environ.get("TEST_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if env_url:
        return env_url
    settings = get_settings()
    return settings.test_database_url or settings.database_url


@pytest.fixture(scope="module")
def es_db_session() -> Session:
    url = _get_test_db_url()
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
def test_horizon_event_study_persistence_idempotency_and_dual_benchmarks(
    es_db_session: Session,
    tmp_path: Path,
) -> None:
    url = _get_test_db_url()
    if url and "pit_research_test" in url:
        prev = os.environ.get("DATABASE_URL")
        os.environ["DATABASE_URL"] = url
        get_settings.cache_clear()
        try:
            cfg = Config("alembic.ini")
            command.upgrade(cfg, "head")
        finally:
            if prev is None:
                os.environ.pop("DATABASE_URL", None)
            else:
                os.environ["DATABASE_URL"] = prev
            get_settings.cache_clear()

    cal = ExchangeCalendarService()
    cal.sync_to_db(es_db_session, "XNAS", date(2024, 1, 1), date(2026, 12, 31))
    cal.sync_to_db(es_db_session, "XNYS", date(2024, 1, 1), date(2026, 12, 31))
    cal.sync_to_db(es_db_session, "XNSE", date(2024, 1, 1), date(2026, 12, 31))
    seed_live_universe(es_db_session, raw_payload_dir=tmp_path / "univ")
    es_db_session.commit()

    aapl = es_db_session.execute(select(Entity).where(Entity.cik == "0000320193")).scalar_one()
    store = RawPayloadStore(tmp_path / "raw")
    provider = YahooFinancePriceProvider(store)
    bars, _, _ = provider.fetch_daily_history(
        aapl.entity_id, "AAPL", "XNAS", "USD", date(2025, 1, 1), date(2026, 11, 1)
    )
    upsert_ohlcv_batch(es_db_session, [b.model_dump() for b in bars])

    edgar = SecEdgarWorker(user_agent=get_settings().sec_user_agent, payload_store=store)
    filings, _ = edgar.fetch_company_filings(
        aapl.entity_id, "0000320193", "XNAS", target_forms={"10-Q", "10-K"}, since_date=date(2025, 2, 1)
    )
    past_filings = [f for f in filings if f.next_exec_session_date <= date(2026, 8, 1)]
    assert len(past_filings) >= 2
    for f in past_filings[:2]:
        upsert_filing(es_db_session, f.model_dump())
    es_db_session.commit()

    service = HorizonEventStudyService()
    out1 = service.run_for_database_filings(
        es_db_session,
        market="US",
        limit=10,
        max_event_date=date(2026, 8, 1),
        report_dir=tmp_path / "reports",
    )
    es_db_session.commit()
    count1 = es_db_session.execute(select(func.count()).select_from(EventStudyResultRecord)).scalar_one()
    assert len(out1) >= 8
    assert count1 >= 8

    out2 = service.run_for_database_filings(
        es_db_session,
        market="US",
        limit=10,
        max_event_date=date(2026, 8, 1),
        sync_benchmarks=False,
    )
    es_db_session.commit()
    count2 = es_db_session.execute(select(func.count()).select_from(EventStudyResultRecord)).scalar_one()
    assert count2 == count1
    assert len(out2) == len(out1)

    t30_rows = [r for r in out1 if r.horizon_days == 30 and r.result_status == "COMPLETE"]
    assert len(t30_rows) >= 1
    assert all(r.calculation_version == CALCULATION_VERSION for r in t30_rows)
    assert all(r.market_car is not None and r.market_bhar is not None for r in t30_rows)
    assert (tmp_path / "reports" / "validation_report.md").exists()
    assert (tmp_path / "reports" / "event_study_summary.json").exists()
