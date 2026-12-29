import os
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from pit_research.calendars import ExchangeCalendarService
from pit_research.config import get_settings
from pit_research.db.engine import create_db_engine
from pit_research.db.models import (
    CorporateAction,
    Entity,
    EodPrice,
    Filing,
    SecurityIdentifier,
)
from pit_research.db.repositories import (
    get_entity_metadata_as_of,
    resolve_identifier_as_of,
    upsert_corporate_actions,
    upsert_filing,
    upsert_ohlcv_batch,
)
from pit_research.ingestion import (
    DataQualityVerifier,
    RawPayloadStore,
    SecEdgarWorker,
    YahooFinancePriceProvider,
)
from pit_research.universe import seed_live_universe


def _get_live_db_url() -> str | None:
    env_url = os.environ.get("TEST_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if env_url:
        return env_url
    settings = get_settings()
    return settings.test_database_url or settings.database_url


@pytest.fixture(scope="module")
def db_session() -> Session:
    url = _get_live_db_url()
    if not url:
        pytest.skip("TEST_DATABASE_URL or DATABASE_URL not configured for live MariaDB integration tests.")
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
def test_migrations_run_on_clean_test_database() -> None:
    url = _get_live_db_url()
    if not url or "pit_research_test" not in url:
        pytest.skip("Clean-DB migration test runs only against pit_research_test.")
    prev_db_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    try:
        from sqlalchemy import inspect as sa_inspect

        engine = create_db_engine(url)
        with engine.begin() as conn:
            tables = set(sa_inspect(conn).get_table_names())
            conn.execute(text("SET FOREIGN_KEY_CHECKS = 0"))
            for tbl in (
                "event_study_results",
                "event_study_observations",
                "event_study_runs",
                "execution_mapping_audit",
                "data_quality_audit",
                "filings",
                "eod_prices",
                "universe_membership",
                "corporate_actions",
                "security_identifiers",
                "entity_metadata_history",
                "entities",
                "calendar_overrides",
                "exchange_calendar",
            ):
                if tbl in tables:
                    conn.execute(text(f"DELETE FROM {tbl}"))
            conn.execute(text("SET FOREIGN_KEY_CHECKS = 1"))
        engine.dispose()

        cfg = Config("alembic.ini")
        command.downgrade(cfg, "base")
        command.upgrade(cfg, "head")
    finally:
        if prev_db_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev_db_url
        get_settings.cache_clear()


@pytest.mark.integration
def test_live_universe_entity_stability_and_temporal_constraints(db_session: Session, tmp_path: Path) -> None:
    cal = ExchangeCalendarService()
    cal.sync_to_db(db_session, "XNYS", date(2024, 1, 1), date(2026, 12, 31))
    cal.sync_to_db(db_session, "XNAS", date(2024, 1, 1), date(2026, 12, 31))
    cal.sync_to_db(db_session, "XNSE", date(2024, 1, 1), date(2026, 12, 31))
    cal.sync_to_db(db_session, "XBOM", date(2024, 1, 1), date(2026, 12, 31))

    counts = seed_live_universe(db_session, raw_payload_dir=tmp_path)
    assert counts["entities"] == 10
    db_session.commit()

    # Verify Meta Platforms historical name stability from real SEC EDGAR formerNames
    meta_ent = db_session.query(Entity).filter(Entity.cik == "0001326801").one()
    old_meta = get_entity_metadata_as_of(db_session, meta_ent.entity_id, datetime(2018, 6, 1, tzinfo=UTC))
    cur_meta = get_entity_metadata_as_of(db_session, meta_ent.entity_id, datetime(2025, 6, 1, tzinfo=UTC))
    assert old_meta is not None and "Facebook" in old_meta.legal_name
    assert cur_meta is not None and "Meta Platforms" in cur_meta.legal_name
    assert old_meta.entity_id == cur_meta.entity_id == meta_ent.entity_id

    # Historical identifier lookup & multi-exchange India listing (RELIANCE on XNSE & 500325 on XBOM)
    aapl_id = resolve_identifier_as_of(db_session, "XNAS", "AAPL", datetime(2025, 6, 1, tzinfo=UTC))
    rel_nse = resolve_identifier_as_of(db_session, "XNSE", "RELIANCE", datetime(2025, 6, 1, tzinfo=UTC))
    rel_bse = resolve_identifier_as_of(db_session, "XBOM", "500325", datetime(2025, 6, 1, tzinfo=UTC))
    assert aapl_id is not None
    assert rel_nse is not None and rel_bse is not None and rel_nse.entity_id == rel_bse.entity_id

    # Overlapping ticker assignment on XNAS must fail via MariaDB trigger
    db_session.add(
        SecurityIdentifier(
            entity_id=meta_ent.entity_id,
            ticker="AAPL",
            exchange="XNAS",
            valid_from=datetime(2024, 1, 1, tzinfo=UTC),
            valid_to=None,
            source_provider="sec_edgar",
            source_record_id="overlap-check",
            raw_payload_ref=meta_ent.raw_payload_ref,
            processing_version="0.1.0",
        )
    )
    with pytest.raises((IntegrityError, OperationalError)):
        db_session.flush()
    db_session.rollback()

    # Non-overlapping historical ticker reuse after delisting succeeds
    twtr_ent = db_session.query(Entity).filter(Entity.cik == "0001418091").one()
    twtr_id = db_session.query(SecurityIdentifier).filter(SecurityIdentifier.entity_id == twtr_ent.entity_id).one()
    if twtr_id.valid_to is not None:
        db_session.add(
            SecurityIdentifier(
                entity_id=meta_ent.entity_id,
                ticker=twtr_id.ticker,
                exchange="XNYS",
                valid_from=twtr_id.valid_to,
                valid_to=None,
                source_provider="sec_edgar",
                source_record_id="reuse-check",
                raw_payload_ref=meta_ent.raw_payload_ref,
                processing_version="0.1.0",
            )
        )
        db_session.flush()
        db_session.rollback()

    # Invalid temporal range (valid_to <= valid_from) rejected by CHECK constraint
    db_session.add(
        SecurityIdentifier(
            entity_id=aapl_id.entity_id,
            ticker="AAPL_INV",
            exchange="XBOM",
            valid_from=datetime(2025, 1, 1, tzinfo=UTC),
            valid_to=datetime(2024, 1, 1, tzinfo=UTC),
            source_provider="sec_edgar",
            source_record_id="invalid-range",
            raw_payload_ref=meta_ent.raw_payload_ref,
            processing_version="0.1.0",
        )
    )
    with pytest.raises((IntegrityError, OperationalError)):
        db_session.flush()
    db_session.rollback()


@pytest.mark.integration
def test_live_prices_corporate_actions_filings_and_partitioning(db_session: Session, tmp_path: Path) -> None:
    seed_live_universe(db_session, raw_payload_dir=tmp_path)
    aapl_ent = db_session.query(Entity).filter(Entity.cik == "0000320193").one()
    store = RawPayloadStore(tmp_path)
    provider = YahooFinancePriceProvider(store)
    bars, actions, _ = provider.fetch_daily_history(
        entity_id=aapl_ent.entity_id,
        symbol="AAPL",
        exchange="XNAS",
        currency="USD",
        start_date=date(2020, 8, 1),
        end_date=date(2020, 9, 15),
    )
    assert len(bars) > 20
    assert any(a.action_type == "SPLIT" and a.split_ratio == Decimal("4.0") for a in actions)

    # Idempotent ingestion + original RAW_UNADJUSTED price preservation despite 4-for-1 split
    upsert_ohlcv_batch(db_session, [b.model_dump() for b in bars])
    upsert_ohlcv_batch(db_session, [b.model_dump() for b in bars])
    upsert_corporate_actions(db_session, [a.model_dump() for a in actions])

    raw_rows = (
        db_session.query(EodPrice)
        .filter(EodPrice.entity_id == aapl_ent.entity_id, EodPrice.adjustment_method == "RAW_UNADJUSTED")
        .all()
    )
    ca_rows = db_session.query(CorporateAction).filter(CorporateAction.entity_id == aapl_ent.entity_id).all()
    assert len(raw_rows) > 10
    assert len(ca_rows) >= 1

    part_rows = db_session.execute(
        text(
            "SELECT PARTITION_NAME, PARTITION_METHOD FROM INFORMATION_SCHEMA.PARTITIONS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'eod_prices' AND PARTITION_NAME IS NOT NULL"
        )
    ).all()
    assert len(part_rows) >= 14 and all(r[1] == "RANGE" for r in part_rows)

    # Live SEC EDGAR filings uniqueness + idempotency
    edgar = SecEdgarWorker(user_agent=get_settings().sec_user_agent, payload_store=store)
    filings, res = edgar.fetch_company_filings(aapl_ent.entity_id, "0000320193", "XNAS", since_date=date(2025, 1, 1))
    assert res.status in ("OK", "PARTIAL") and len(filings) >= 1
    first_f = filings[0].model_dump()
    id1 = upsert_filing(db_session, first_f)
    id2 = upsert_filing(db_session, first_f)
    assert id1 == id2

    dup = Filing(
        entity_id=aapl_ent.entity_id,
        market="US",
        exchange="XNAS",
        filing_type=first_f["filing_type"],
        accession_number=first_f["accession_number"],
        source_published_at=first_f["source_published_at"],
        source_timezone="America/New_York",
        published_at_utc=first_f["published_at_utc"],
        next_exec_session_open_utc=first_f["next_exec_session_open_utc"],
        next_exec_session_date=first_f["next_exec_session_date"],
        source_provider="sec_edgar",
        source_record_id=f"dup-{uuid4()}",
        raw_payload_reference=first_f["raw_payload_reference"],
        payload_sha256=first_f["payload_sha256"],
        processing_version="0.1.0",
        ingestion_status="VERIFIED",
    )
    db_session.add(dup)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()

    report = DataQualityVerifier().run_db_verification(db_session, persist=True)
    assert report.run_id is not None
    db_session.rollback()
