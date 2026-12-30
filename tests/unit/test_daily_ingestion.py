from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.orm import Session

from pit_research.calendars import map_to_next_exec_session
from pit_research.config import get_settings
from pit_research.db.engine import create_db_engine
from pit_research.db.models import Entity, IngestionCheckpoint, SecurityIdentifier
from pit_research.ingestion import (
    IngestedFiling,
    classify_and_validate_filings,
    compute_checkpoint_window,
)


def test_compute_checkpoint_window_bounds() -> None:
    today = date(2026, 12, 29)
    assert compute_checkpoint_window([], today, overlap_days=3, default_lookback_days=7) == (
        date(2026, 12, 22),
        today,
    )

    ckpt_recent = IngestionCheckpoint(
        entity_id=uuid4(),
        market="US",
        exchange="XNAS",
        source_provider="sec_edgar",
        data_domain="FILINGS",
        status="OK",
        last_source_date=date(2026, 12, 28),
        records_ingested=10,
        records_rejected=0,
        details_json={},
    )
    assert compute_checkpoint_window([ckpt_recent], today, overlap_days=3) == (date(2026, 12, 25), today)

    ckpt_old = IngestionCheckpoint(
        entity_id=uuid4(),
        market="IN",
        exchange="XNSE",
        source_provider="nse_india",
        data_domain="FILINGS",
        status="OK",
        last_source_date=date(2026, 1, 1),
        records_ingested=5,
        records_rejected=0,
        details_json={},
    )
    assert compute_checkpoint_window([ckpt_old], today, max_lookback_days=30) == (date(2026, 11, 29), today)


def test_classify_filings_dedup_validation_and_alerts_against_test_db(tmp_path: Path) -> None:
    settings = get_settings()
    url = settings.test_database_url or settings.database_url
    engine = create_db_engine(url)
    with Session(engine) as session:
        ent = session.execute(select(Entity)).scalars().first()
        ent_id = ent.entity_id if ent is not None else uuid4()
        ident = SecurityIdentifier(
            identifier_id=uuid4(),
            entity_id=ent_id,
            ticker="AAPL",
            exchange="XNAS",
            valid_from=datetime(1994, 1, 1, tzinfo=UTC),
            valid_to=None,
            source_provider="sec_edgar",
            source_record_id="test",
            raw_payload_ref="test",
            processing_version="0.1.0",
        )
        pub = datetime(2026, 12, 28, 21, 30, tzinfo=UTC)
        mapped = map_to_next_exec_session("XNAS", pub)

        valid_new = IngestedFiling(
            entity_id=ent_id,
            market="US",
            exchange="XNAS",
            filing_type="8-K",
            accession_number="0000320193-26-999001",
            source_published_at=pub,
            source_timezone="America/New_York",
            published_at_utc=pub,
            next_exec_session_open_utc=mapped.next_exec_session_open_utc,
            next_exec_session_date=mapped.next_exec_session_date,
            source_provider="sec_edgar",
            source_record_id="0000320193-26-999001",
            retrieved_at=datetime(2026, 12, 29, 0, 0, tzinfo=UTC),
            raw_payload_reference=str(tmp_path / "payload.json"),
            payload_sha256="a" * 64,
            processing_version="0.1.0",
        )
        dup_exact = valid_new.model_copy()
        already_in_db = valid_new.model_copy(
            update={"source_record_id": "0000320193-26-999002", "accession_number": "0000320193-26-999002"}
        )
        bad_lookahead = IngestedFiling(
            entity_id=ent_id,
            market="US",
            exchange="XNAS",
            filing_type="10-Q",
            accession_number="0000320193-26-999003",
            reporting_period_end=pub.date(),
            source_published_at=pub,
            source_timezone="America/New_York",
            published_at_utc=pub,
            next_exec_session_open_utc=mapped.next_exec_session_open_utc,
            next_exec_session_date=mapped.next_exec_session_date,
            source_provider="sec_edgar",
            source_record_id="0000320193-26-999003",
            retrieved_at=datetime(2026, 12, 29, 0, 0, tzinfo=UTC),
            raw_payload_reference=str(tmp_path / "payload.json"),
            payload_sha256="c" * 64,
            processing_version="0.1.0",
        )
        cal_mismatch = valid_new.model_copy(
            update={
                "source_record_id": "0000320193-26-999004",
                "accession_number": "0000320193-26-999004",
                "next_exec_session_open_utc": datetime(2026, 12, 29, 13, 30, tzinfo=UTC),
            }
        )

        to_persist, inserted, updated, dup_ignored, rejected, alerts, _ = classify_and_validate_filings(
            session=session,
            filings=[valid_new, dup_exact, already_in_db, bad_lookahead, cal_mismatch],
            idents_by_entity={ent_id: [ident]},
            calendar_sessions={},
            existing_by_source={
                ("sec_edgar", "0000320193-26-999002"): ("a" * 64, pub, mapped.next_exec_session_open_utc)
            },
            existing_by_accession={("sec_edgar", "0000320193-26-999002"): "0000320193-26-999002"},
            retrieved_at_ref=datetime(2026, 12, 29, 12, 0, tzinfo=UTC),
        )
        assert len(to_persist) == 1
        assert inserted == 1
        assert updated == 0
        assert dup_ignored == 2
        assert rejected == 2
        alert_codes = {a.code for a in alerts}
        assert "TIMESTAMP_VALIDATION_FAILURE" in alert_codes
        assert "CALENDAR_INCONSISTENCY" in alert_codes
