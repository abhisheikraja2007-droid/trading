import os
from datetime import UTC, date, datetime
from decimal import Decimal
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
    EntityMetadataHistory,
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


def _make_entity(eid_tag: str, country: str = "US", cik: str | None = None, isin: str | None = None) -> Entity:
    eid = uuid4()
    return Entity(
        entity_id=eid,
        entity_type="EQUITY",
        primary_country=country,
        legal_name=f"Test Corp {eid_tag}",
        country=country,
        sector="Technology",
        status="ACTIVE",
        cik=cik,
        isin=isin,
        source_provider="test_suite",
        source_record_id=f"ent-{eid_tag}-{eid}",
        raw_payload_ref="test://entity",
        processing_version="0.1.0",
    )


@pytest.mark.integration
def test_entity_uuid_stable_through_renaming(db_session: Session) -> None:
    ent = _make_entity("rename", cik=f"0003{str(uuid4().int)[:6]}")
    db_session.add(ent)
    t0 = datetime(2015, 1, 1, tzinfo=UTC)
    t1 = datetime(2021, 10, 28, tzinfo=UTC)
    db_session.add_all(
        [
            EntityMetadataHistory(
                entity_id=ent.entity_id,
                legal_name="Old Name Corp",
                listing_status="ACTIVE",
                primary_exchange="XNAS",
                currency="USD",
                valid_from=t0,
                valid_to=t1,
                source_provider="test_suite",
                source_record_id="m-old",
                source_published_at=t0,
                source_timezone="America/New_York",
                raw_payload_ref="test://old",
                processing_version="0.1.0",
            ),
            EntityMetadataHistory(
                entity_id=ent.entity_id,
                legal_name="Renamed Holdings Inc.",
                listing_status="ACTIVE",
                primary_exchange="XNAS",
                currency="USD",
                valid_from=t1,
                valid_to=None,
                source_provider="test_suite",
                source_record_id="m-new",
                source_published_at=t1,
                source_timezone="America/New_York",
                raw_payload_ref="test://new",
                processing_version="0.1.0",
            ),
        ]
    )
    ent.legal_name = "Renamed Holdings Inc."
    ent.updated_at = t1
    db_session.flush()

    m_old = get_entity_metadata_as_of(db_session, ent.entity_id, datetime(2020, 1, 1, tzinfo=UTC))
    m_new = get_entity_metadata_as_of(db_session, ent.entity_id, datetime(2022, 1, 1, tzinfo=UTC))
    assert m_old is not None and m_old.entity_id == ent.entity_id and m_old.legal_name == "Old Name Corp"
    assert m_new is not None and m_new.entity_id == ent.entity_id and m_new.legal_name == "Renamed Holdings Inc."
    db_session.rollback()


@pytest.mark.integration
def test_identifier_overlap_multi_exchange_reuse_null_and_invalid_ranges(db_session: Session) -> None:
    tag = str(uuid4().int)[:6]
    e1 = _make_entity(f"e1-{tag}", country="IN", isin=f"INE{tag}01")
    e2 = _make_entity(f"e2-{tag}", country="IN", isin=f"INE{tag}02")
    db_session.add_all([e1, e2])
    db_session.flush()

    t0 = datetime(2018, 1, 1, tzinfo=UTC)
    t1 = datetime(2021, 1, 1, tzinfo=UTC)
    t2 = datetime(2020, 6, 1, tzinfo=UTC)

    # Same ticker & ISIN across two DIFFERENT exchanges (XNSE vs XBOM) simultaneously is valid
    db_session.add_all(
        [
            SecurityIdentifier(
                entity_id=e1.entity_id,
                ticker=f"DUAL_{tag}",
                isin=e1.isin,
                exchange="XNSE",
                valid_from=t0,
                valid_to=t1,
                source_provider="test_suite",
                source_record_id="dual-nse",
                raw_payload_ref="test://nse",
                processing_version="0.1.0",
            ),
            SecurityIdentifier(
                entity_id=e1.entity_id,
                ticker=f"DUAL_{tag}",
                isin=e1.isin,
                exchange="XBOM",
                valid_from=t0,
                valid_to=None,
                source_provider="test_suite",
                source_record_id="dual-bse",
                raw_payload_ref="test://bse",
                processing_version="0.1.0",
            ),
        ]
    )
    db_session.flush()

    # Non-overlapping historical ticker reuse on XNSE at [t1, NULL) must succeed
    db_session.add(
        SecurityIdentifier(
            entity_id=e2.entity_id,
            ticker=f"DUAL_{tag}",
            isin=e2.isin,
            exchange="XNSE",
            valid_from=t1,
            valid_to=None,
            source_provider="test_suite",
            source_record_id="reuse-nse",
            raw_payload_ref="test://reuse",
            processing_version="0.1.0",
        )
    )
    db_session.flush()

    # Historical identifier lookup + NULL valid_to check
    hist_id = resolve_identifier_as_of(db_session, "XNSE", f"DUAL_{tag}", datetime(2019, 6, 1, tzinfo=UTC))
    reused_id = resolve_identifier_as_of(db_session, "XNSE", f"DUAL_{tag}", datetime(2024, 6, 1, tzinfo=UTC))
    assert hist_id is not None and hist_id.entity_id == e1.entity_id
    assert reused_id is not None and reused_id.entity_id == e2.entity_id

    # Overlapping ticker assignment on XNSE fails via trigger
    e3 = _make_entity(f"e3-{tag}", country="IN")
    db_session.add(e3)
    db_session.flush()
    db_session.add(
        SecurityIdentifier(
            entity_id=e3.entity_id,
            ticker=f"DUAL_{tag}",
            exchange="XNSE",
            valid_from=t2,
            valid_to=None,
            source_provider="test_suite",
            source_record_id="overlap-nse",
            raw_payload_ref="test://overlap",
            processing_version="0.1.0",
        )
    )
    with pytest.raises((IntegrityError, OperationalError)):
        db_session.flush()
    db_session.rollback()

    # Invalid temporal range (valid_to <= valid_from) rejected by CHECK constraint
    e4 = _make_entity(f"e4-{tag}")
    db_session.add(e4)
    db_session.flush()
    db_session.add(
        SecurityIdentifier(
            entity_id=e4.entity_id,
            ticker=f"BAD_{tag}",
            exchange="XNYS",
            valid_from=t1,
            valid_to=t0,
            source_provider="test_suite",
            source_record_id="bad-range",
            raw_payload_ref="test://bad",
            processing_version="0.1.0",
        )
    )
    with pytest.raises((IntegrityError, OperationalError)):
        db_session.flush()
    db_session.rollback()


@pytest.mark.integration
def test_corporate_actions_preserve_prices_and_partitioned_eod_idempotency(db_session: Session) -> None:
    tag = str(uuid4().int)[:6]
    parent = _make_entity(f"parent-{tag}")
    succ = _make_entity(f"succ-{tag}")
    db_session.add_all([parent, succ])
    db_session.flush()

    raw_ts = datetime(2020, 8, 31, 20, 0, tzinfo=UTC)
    bar = {
        "entity_id": parent.entity_id,
        "exchange": "XNAS",
        "timestamp": raw_ts,
        "trade_date": date(2020, 8, 31),
        "open": Decimal("500.00"),
        "high": Decimal("510.00"),
        "low": Decimal("495.00"),
        "close": Decimal("504.00"),
        "adjusted_close": Decimal("126.00"),
        "split_factor": Decimal("4.0"),
        "face_value": Decimal("1.00"),
        "volume": 2000000,
        "currency": "USD",
        "adjustment_method": "RAW_UNADJUSTED",
        "is_missing": False,
        "source_provider": "test_suite",
        "source_record_id": f"eod-{tag}",
        "retrieved_at": raw_ts,
        "raw_payload_ref": "test://eod",
        "processing_version": "0.1.0",
        "data_quality_status": "VERIFIED",
    }
    upsert_ohlcv_batch(db_session, [bar])
    upsert_ohlcv_batch(db_session, [bar])

    upsert_corporate_actions(
        db_session,
        [
            {
                "entity_id": parent.entity_id,
                "action_type": "SPLIT",
                "ex_date": date(2020, 8, 31),
                "announced_at": datetime(2020, 7, 30, 20, 30, tzinfo=UTC),
                "effective_at": raw_ts,
                "source_published_at": datetime(2020, 7, 30, 20, 30, tzinfo=UTC),
                "split_ratio": Decimal("4.0"),
                "ratio_numerator": Decimal("4"),
                "ratio_denominator": Decimal("1"),
                "previous_entity_id": parent.entity_id,
                "successor_entity_id": succ.entity_id,
                "adjustment_methodology": "STOCK_SPLIT_RATIO",
                "source_provider": "test_suite",
                "source_record_id": f"split-{tag}",
                "source_timezone": "America/New_York",
                "retrieved_at_utc": raw_ts,
                "raw_payload_ref": "test://split",
                "processing_version": "0.1.0",
                "metadata_json": {"note": "4-for-1 split"},
            }
        ],
    )
    db_session.flush()

    stored_prices = db_session.query(EodPrice).filter(EodPrice.entity_id == parent.entity_id).all()
    stored_ca = db_session.query(CorporateAction).filter(CorporateAction.entity_id == parent.entity_id).all()
    assert len(stored_prices) == 1
    assert stored_prices[0].close == Decimal("504.000000")
    assert len(stored_ca) == 1
    assert stored_ca[0].split_ratio == Decimal("4.00000000")

    part_rows = db_session.execute(
        text(
            "SELECT PARTITION_NAME, PARTITION_METHOD FROM INFORMATION_SCHEMA.PARTITIONS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'eod_prices' AND PARTITION_NAME IS NOT NULL"
        )
    ).all()
    assert len(part_rows) >= 14
    assert all(r[1] == "RANGE" for r in part_rows)
    db_session.rollback()


@pytest.mark.integration
def test_filing_uniqueness_and_migration_roundtrip(db_session: Session) -> None:
    tag = str(uuid4().int)[:6]
    ent = _make_entity(f"fil-{tag}")
    db_session.add(ent)
    db_session.flush()

    filing_row = {
        "entity_id": ent.entity_id,
        "market": "US",
        "exchange": "XNAS",
        "filing_type": "8-K",
        "accession_number": f"0000320193-25-{tag}",
        "headline": "Q1 Results",
        "reporting_period_end": date(2020, 3, 31),
        "source_published_at": datetime(2020, 4, 29, 20, 5, tzinfo=UTC),
        "source_timezone": "America/New_York",
        "published_at_utc": datetime(2020, 4, 29, 20, 5, tzinfo=UTC),
        "next_exec_session_open_utc": datetime(2020, 4, 30, 13, 30, tzinfo=UTC),
        "next_exec_session_date": date(2020, 4, 30),
        "source_provider": "sec_edgar",
        "source_record_id": f"acc-{tag}",
        "source_url": "https://www.sec.gov/Archives/test",
        "retrieved_at": datetime(2020, 4, 30, tzinfo=UTC),
        "raw_payload_reference": "test://filing",
        "payload_sha256": "abc123",
        "processing_version": "0.1.0",
        "ingestion_status": "VERIFIED",
    }
    f1 = upsert_filing(db_session, filing_row)
    f2 = upsert_filing(db_session, filing_row)
    assert f1 == f2

    dup = Filing(
        entity_id=ent.entity_id,
        market="US",
        exchange="XNAS",
        filing_type="8-K",
        accession_number=f"0000320193-25-{tag}",
        source_published_at=datetime(2020, 4, 29, 20, 5, tzinfo=UTC),
        source_timezone="America/New_York",
        published_at_utc=datetime(2020, 4, 29, 20, 5, tzinfo=UTC),
        next_exec_session_open_utc=datetime(2020, 4, 30, 13, 30, tzinfo=UTC),
        next_exec_session_date=date(2020, 4, 30),
        source_provider="sec_edgar",
        source_record_id=f"different-rec-{tag}",
        raw_payload_reference="test://filing2",
        payload_sha256="def456",
        processing_version="0.1.0",
        ingestion_status="VERIFIED",
    )
    db_session.add(dup)
    with pytest.raises(IntegrityError):
        db_session.flush()
    db_session.rollback()

    cal = ExchangeCalendarService()
    synced = cal.sync_to_db(db_session, "XNYS", date(2025, 1, 1), date(2025, 1, 31))
    assert synced == 31
    counts = seed_sandbox_universe(db_session)
    assert counts["entities"] == 12
    report = DataQualityVerifier().run_db_verification(db_session, persist=True)
    assert report.failed == 0
    db_session.rollback()


@pytest.mark.integration
def test_migrations_run_on_clean_test_database() -> None:
    url = _get_live_db_url()
    if not url or "pit_research_test" not in url:
        pytest.skip("Clean-DB migration test runs only against pit_research_test.")
    prev_db_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    try:
        cfg = Config("alembic.ini")
        command.downgrade(cfg, "base")
        command.upgrade(cfg, "head")
    finally:
        if prev_db_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = prev_db_url
        get_settings.cache_clear()
