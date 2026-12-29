import json
import os
from pathlib import Path

import pytest
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from pit_research.config import get_settings
from pit_research.db.engine import create_db_engine
from pit_research.db.models import (
    CorporateAction,
    Entity,
    EntityMetadataHistory,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.universe import (
    SANDBOX_48_UNIVERSE_NAME,
    discover_sandbox_universe_48,
    generate_universe_reports,
    load_universe_bundle,
    validate_bundle,
    validate_universe_in_db,
)


def _get_test_db_url() -> str | None:
    env_url = os.environ.get("TEST_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if env_url:
        return env_url
    settings = get_settings()
    return settings.test_database_url or settings.database_url


@pytest.fixture(scope="module")
def sandbox_db_session() -> Session:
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
def test_sandbox_48_universe_live_discovery_idempotency_and_acceptance_gate(
    sandbox_db_session: Session,
    tmp_path: Path,
) -> None:
    bundle = discover_sandbox_universe_48(
        universe_name=SANDBOX_48_UNIVERSE_NAME,
        raw_payload_dir=tmp_path / "raw",
    )
    pre_report = validate_bundle(bundle)
    assert pre_report.passed is True, pre_report.failures
    assert pre_report.total_entities == 48
    assert pre_report.active_in_count == 20
    assert pre_report.active_us_count == 20
    assert pre_report.distressed_delisted_count == 8

    counts_1 = load_universe_bundle(sandbox_db_session, bundle)
    sandbox_db_session.commit()
    counts_2 = load_universe_bundle(sandbox_db_session, bundle)
    sandbox_db_session.commit()
    assert counts_1["entities"] == 48
    assert counts_2["entities"] == 48

    db_report = validate_universe_in_db(sandbox_db_session, SANDBOX_48_UNIVERSE_NAME)
    assert db_report.passed is True, db_report.failures
    assert db_report.total_entities == 48
    assert db_report.active_in_count == 20
    assert db_report.active_us_count == 20
    assert db_report.distressed_delisted_count == 8
    assert db_report.duplicate_entities == 0
    assert db_report.overlapping_identifier_intervals == 0
    assert db_report.overlapping_metadata_intervals == 0
    assert db_report.us_sec_cik_coverage == "24/24"
    assert db_report.us_isin_coverage == "0/24"
    assert len(bundle.missing_identifiers) >= 24

    mem_rows = (
        sandbox_db_session.execute(
            select(UniverseMembership).where(UniverseMembership.universe_name == SANDBOX_48_UNIVERSE_NAME)
        )
        .scalars()
        .all()
    )
    bases = {m.membership_basis for m in mem_rows}
    assert "CURRENT_INDEX_CONSTITUENT" in bases
    assert "SELECTED_RESEARCH_SAMPLE" in bases

    yesbank_id = (
        sandbox_db_session.execute(
            select(SecurityIdentifier.entity_id).where(
                SecurityIdentifier.ticker == "YESBANK",
                SecurityIdentifier.exchange == "XNSE",
            )
        )
        .scalars()
        .first()
    )
    assert yesbank_id is not None
    yesbank_ent = sandbox_db_session.get(Entity, yesbank_id)
    assert yesbank_ent is not None
    assert yesbank_ent.status == "RECONSTRUCTED"
    assert yesbank_ent.isin == "INE528G01035"
    yes_meta = (
        sandbox_db_session.execute(
            select(EntityMetadataHistory)
            .where(EntityMetadataHistory.entity_id == yesbank_id)
            .order_by(EntityMetadataHistory.valid_from.asc())
        )
        .scalars()
        .all()
    )
    assert len(yes_meta) >= 2
    assert yes_meta[-1].listing_status == "ACTIVE"
    yes_ca = (
        sandbox_db_session.execute(
            select(CorporateAction).where(
                CorporateAction.entity_id == yesbank_id,
                CorporateAction.action_type == "RECONSTRUCTION",
            )
        )
        .scalars()
        .first()
    )
    assert yes_ca is not None
    assert yes_ca.announced_at is not None
    assert yes_ca.announced_at < yes_ca.effective_at

    hdfc_id = (
        sandbox_db_session.execute(
            select(SecurityIdentifier.entity_id).where(
                SecurityIdentifier.ticker == "HDFC",
                SecurityIdentifier.exchange == "XNSE",
            )
        )
        .scalars()
        .first()
    )
    hdfcbank_id = (
        sandbox_db_session.execute(
            select(SecurityIdentifier.entity_id).where(
                SecurityIdentifier.ticker == "HDFCBANK",
                SecurityIdentifier.exchange == "XNSE",
            )
        )
        .scalars()
        .first()
    )
    assert hdfc_id is not None and hdfcbank_id is not None
    hdfc_ca = (
        sandbox_db_session.execute(
            select(CorporateAction).where(
                CorporateAction.entity_id == hdfc_id,
                CorporateAction.action_type == "MERGER",
            )
        )
        .scalars()
        .first()
    )
    assert hdfc_ca is not None
    assert hdfc_ca.successor_entity_id == hdfcbank_id

    out_paths = generate_universe_reports(
        bundle,
        db_report,
        tmp_path / "reports",
        ["test run log"],
    )
    for key, p in out_paths.items():
        assert p.exists(), f"Missing report {key}"
    parsed_miss = json.loads(out_paths["missing_identifiers"].read_text(encoding="utf-8"))
    assert len(parsed_miss) == len(bundle.missing_identifiers)
