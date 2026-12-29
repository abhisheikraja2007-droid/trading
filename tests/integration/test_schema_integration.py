import os
from datetime import UTC, date, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from pit_research.calendars import ExchangeCalendarService
from pit_research.config import get_settings
from pit_research.db.engine import create_db_engine
from pit_research.db.models import Entity, EntityMetadataHistory, SecurityIdentifier
from pit_research.db.repositories import (
    get_entity_metadata_as_of,
    resolve_identifier_as_of,
    upsert_filing,
    upsert_ohlcv_batch,
)
from pit_research.ingestion import DataQualityVerifier
from pit_research.universe import seed_sandbox_universe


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
def test_mariadb_temporal_overlap_triggers_and_symbol_collision(db_session: Session) -> None:
    eid = uuid4()
    eid2 = uuid4()
    db_session.add_all(
        [
            Entity(
                entity_id=eid,
                entity_type="EQUITY",
                primary_country="US",
                cik=f"0000{str(eid.int)[:6]}",
                source_provider="test_suite",
                source_record_id=f"ent-{eid}",
                raw_payload_ref="test://entity",
                processing_version="0.1.0",
            ),
            Entity(
                entity_id=eid2,
                entity_type="EQUITY",
                primary_country="US",
                cik=f"0000{str(eid2.int)[:6]}",
                source_provider="test_suite",
                source_record_id=f"ent-{eid2}",
                raw_payload_ref="test://entity2",
                processing_version="0.1.0",
            ),
        ]
    )
    db_session.flush()

    t0 = datetime(2020, 1, 1, tzinfo=UTC)
    t1 = datetime(2022, 1, 1, tzinfo=UTC)
    t2 = datetime(2021, 6, 1, tzinfo=UTC)

    db_session.add(
        EntityMetadataHistory(
            entity_id=eid,
            legal_name="Test Corp Old",
            listing_status="ACTIVE",
            primary_exchange="XNYS",
            currency="USD",
            valid_from=t0,
            valid_to=t1,
            source_provider="test_suite",
            source_record_id="m1",
            source_published_at=t0,
            source_timezone="America/New_York",
            raw_payload_ref="test://m1",
            processing_version="0.1.0",
        )
    )
    db_session.flush()

    db_session.add(
        EntityMetadataHistory(
            entity_id=eid,
            legal_name="Test Corp Overlap",
            listing_status="ACTIVE",
            primary_exchange="XNYS",
            currency="USD",
            valid_from=t2,
            valid_to=None,
            source_provider="test_suite",
            source_record_id="m2",
            source_published_at=t2,
            source_timezone="America/New_York",
            raw_payload_ref="test://m2",
            processing_version="0.1.0",
        )
    )
    with pytest.raises((IntegrityError, OperationalError)):
        db_session.flush()
    db_session.rollback()

    db_session.add(
        Entity(
            entity_id=eid2,
            entity_type="EQUITY",
            primary_country="US",
            cik=f"0002{str(eid2.int)[:6]}",
            source_provider="test_suite",
            source_record_id=f"ent2-{eid2}",
            raw_payload_ref="test://entity2",
            processing_version="0.1.0",
        )
    )
    db_session.flush()
    db_session.add(
        SecurityIdentifier(
            entity_id=eid2,
            exchange="XNYS",
            id_type="TICKER",
            id_value=f"SYMCOL_{str(eid2.int)[:4]}",
            valid_from=t0,
            valid_to=t1,
            source_provider="test_suite",
            source_record_id="s1",
            raw_payload_ref="test://s1",
            processing_version="0.1.0",
        )
    )
    db_session.flush()

    db_session.add(
        SecurityIdentifier(
            entity_id=eid2,
            exchange="XNYS",
            id_type="TICKER",
            id_value=f"SYMCOL_{str(eid2.int)[:4]}",
            valid_from=t2,
            valid_to=None,
            source_provider="test_suite",
            source_record_id="s2",
            raw_payload_ref="test://s2",
            processing_version="0.1.0",
        )
    )
    with pytest.raises((IntegrityError, OperationalError)):
        db_session.flush()
    db_session.rollback()


@pytest.mark.integration
def test_as_of_identifier_and_idempotent_upserts(db_session: Session) -> None:
    eid = uuid4()
    entity = Entity(
        entity_id=eid,
        entity_type="EQUITY",
        primary_country="US",
        cik=f"0001{str(eid.int)[:6]}",
        source_provider="test_suite",
        source_record_id=f"ent-asof-{eid}",
        raw_payload_ref="test://entity",
        processing_version="0.1.0",
    )
    db_session.add(entity)
    t0 = datetime(2015, 1, 1, tzinfo=UTC)
    t1 = datetime(2021, 10, 28, tzinfo=UTC)

    db_session.add_all(
        [
            EntityMetadataHistory(
                entity_id=eid,
                legal_name="Facebook, Inc.",
                listing_status="ACTIVE",
                primary_exchange="XNAS",
                currency="USD",
                valid_from=t0,
                valid_to=t1,
                source_provider="test_suite",
                source_record_id="fb-meta",
                source_published_at=t0,
                source_timezone="America/New_York",
                raw_payload_ref="test://fb",
                processing_version="0.1.0",
            ),
            EntityMetadataHistory(
                entity_id=eid,
                legal_name="Meta Platforms, Inc.",
                listing_status="ACTIVE",
                primary_exchange="XNAS",
                currency="USD",
                valid_from=t1,
                valid_to=None,
                source_provider="test_suite",
                source_record_id="meta-meta",
                source_published_at=t1,
                source_timezone="America/New_York",
                raw_payload_ref="test://meta",
                processing_version="0.1.0",
            ),
            SecurityIdentifier(
                entity_id=eid,
                exchange="XNAS",
                id_type="TICKER",
                id_value="FB_TEST",
                valid_from=t0,
                valid_to=t1,
                source_provider="test_suite",
                source_record_id="fb-id",
                raw_payload_ref="test://fb-id",
                processing_version="0.1.0",
            ),
            SecurityIdentifier(
                entity_id=eid,
                exchange="XNAS",
                id_type="TICKER",
                id_value="META_TEST",
                valid_from=t1,
                valid_to=None,
                source_provider="test_suite",
                source_record_id="meta-id",
                raw_payload_ref="test://meta-id",
                processing_version="0.1.0",
            ),
        ]
    )
    db_session.flush()

    old_meta = get_entity_metadata_as_of(db_session, eid, datetime(2020, 5, 1, tzinfo=UTC))
    assert old_meta is not None and old_meta.legal_name == "Facebook, Inc."
    new_meta = get_entity_metadata_as_of(db_session, eid, t1)
    assert new_meta is not None and new_meta.legal_name == "Meta Platforms, Inc."

    assert resolve_identifier_as_of(db_session, "XNAS", "TICKER", "META_TEST", datetime(2020, 5, 1, tzinfo=UTC)) is None
    resolved = resolve_identifier_as_of(db_session, "XNAS", "TICKER", "FB_TEST", datetime(2020, 5, 1, tzinfo=UTC))
    assert resolved is not None and resolved.entity_id == eid

    ohlcv_row = {
        "entity_id": eid,
        "exchange": "XNAS",
        "trade_ts_utc": datetime(2020, 5, 1, 20, 0, tzinfo=UTC),
        "adjustment_methodology": "RAW_UNADJUSTED",
        "trade_date": date(2020, 5, 1),
        "open": Decimal("201.50"),
        "high": Decimal("205.00"),
        "low": Decimal("200.10"),
        "close": Decimal("202.27"),
        "adj_close": Decimal("202.27"),
        "volume": 1500000,
        "currency": "USD",
        "is_missing": False,
        "source_provider": "test_suite",
        "source_record_id": "ohlcv-1",
        "retrieved_at_utc": datetime(2020, 5, 2, tzinfo=UTC),
        "raw_payload_ref": "test://ohlcv",
        "processing_version": "0.1.0",
        "data_quality_status": "VERIFIED",
    }
    upsert_ohlcv_batch(db_session, [ohlcv_row])
    upsert_ohlcv_batch(db_session, [ohlcv_row])

    filing_row = {
        "entity_id": eid,
        "market": "US",
        "exchange": "XNAS",
        "filing_type": "8-K",
        "headline": "Q1 Results",
        "period_end_date": date(2020, 3, 31),
        "source_published_at": datetime(2020, 4, 29, 20, 5, tzinfo=UTC),
        "source_timezone": "America/New_York",
        "published_at_utc": datetime(2020, 4, 29, 20, 5, tzinfo=UTC),
        "next_exec_session_open_utc": datetime(2020, 4, 30, 13, 30, tzinfo=UTC),
        "next_exec_session_date": date(2020, 4, 30),
        "source_provider": "sec_edgar",
        "source_record_id": f"acc-{eid}",
        "source_url": "https://www.sec.gov/Archives/test",
        "retrieved_at_utc": datetime(2020, 4, 30, tzinfo=UTC),
        "raw_payload_ref": "test://filing",
        "payload_sha256": "abc123",
        "processing_version": "0.1.0",
        "data_quality_status": "VERIFIED",
    }
    f1 = upsert_filing(db_session, filing_row)
    f2 = upsert_filing(db_session, filing_row)
    assert f1 == f2
    db_session.rollback()


@pytest.mark.integration
def test_calendar_seed_and_dq_pipeline_roundtrip(db_session: Session) -> None:
    cal = ExchangeCalendarService()
    synced = cal.sync_to_db(db_session, "XNYS", date(2025, 1, 1), date(2025, 1, 31))
    assert synced == 31
    counts = seed_sandbox_universe(db_session)
    assert counts["entities"] == 12
    report = DataQualityVerifier().run_db_verification(db_session, persist=True)
    assert report.failed == 0
    db_session.rollback()
