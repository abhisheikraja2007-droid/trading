from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError

from pit_research.api.app import create_app
from pit_research.config import get_settings
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.temporal import OPEN_ENDED_VALID_TO
from pit_research.forensics.rules import get_default_forensic_rules
from pit_research.macro.providers import get_default_macro_factors
from pit_research.phase2.contracts import (
    ForensicFlagCandidate,
    MacroExposureRecord,
)
from pit_research.phase2.repositories import (
    query_forensic_flags_as_of,
    query_macro_exposure_as_of,
    upsert_entity_macro_exposures,
    upsert_forensic_flags,
    upsert_forensic_rule_versions,
    upsert_macro_series,
)


def _get_existing_entity_id(test_url: str) -> str:
    engine = get_engine(test_url)
    with engine.begin() as conn:
        row = conn.execute(text("SELECT entity_id FROM entities LIMIT 1")).fetchone()
        if row is not None:
            return str(row[0])
        eid = str(uuid4())
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES (:eid, 'EQUITY', 'US', 'Integration Entity Inc', 'US', "
                "'ACTIVE', 'test_prov', :src, 'ref', 'v1')"
            ),
            {"eid": eid, "src": f"test_{eid}"},
        )
        return eid


@pytest.mark.integration
def test_mariadb_application_time_period_without_overlaps_and_constraints() -> None:
    settings = get_settings()
    test_url = settings.test_database_url
    eid = _get_existing_entity_id(test_url)
    ent_uuid = UUID(eid)

    with session_scope(test_url) as session:
        rules = get_default_forensic_rules("US")
        upsert_forensic_rule_versions(session, rules)
        upsert_macro_series(session, get_default_macro_factors()[:2])

        f1 = datetime(2025, 1, 1, tzinfo=UTC)
        t1 = datetime(2025, 6, 1, tzinfo=UTC)
        f2 = datetime(2025, 6, 1, tzinfo=UTC)

        upsert_entity_macro_exposures(
            session,
            [
                MacroExposureRecord(
                    entity_id=ent_uuid,
                    factor_id="US_10Y_YIELD",
                    exchange="XNAS",
                    window_sessions=60,
                    as_of_date=t1.date(),
                    as_of_utc=t1,
                    valid_from=f1,
                    valid_to=t1,
                    sample_size=60,
                    rolling_corr=0.12,
                    rolling_beta=0.35,
                    beta_std_error=0.10,
                    t_statistic=3.5,
                    p_value=0.001,
                    r_squared=0.18,
                    is_significant_5pct=True,
                    exposure_status="COMPUTED",
                    calculation_version="phase2_test_v1",
                    computed_at_utc=t1,
                    lineage_json={"test": True},
                ),
                MacroExposureRecord(
                    entity_id=ent_uuid,
                    factor_id="US_10Y_YIELD",
                    exchange="XNAS",
                    window_sessions=60,
                    as_of_date=datetime(2025, 7, 1, tzinfo=UTC).date(),
                    as_of_utc=datetime(2025, 7, 1, tzinfo=UTC),
                    valid_from=f2,
                    valid_to=OPEN_ENDED_VALID_TO,
                    sample_size=60,
                    rolling_corr=0.20,
                    rolling_beta=0.45,
                    beta_std_error=0.11,
                    t_statistic=4.0,
                    p_value=0.0002,
                    r_squared=0.22,
                    is_significant_5pct=True,
                    exposure_status="COMPUTED",
                    calculation_version="phase2_test_v1",
                    computed_at_utc=datetime(2025, 7, 1, tzinfo=UTC),
                    lineage_json={"test": True},
                ),
            ],
        )
        session.flush()

        active_mid = query_macro_exposure_as_of(session, ent_uuid, datetime(2025, 3, 15, tzinfo=UTC))
        assert any(r.rolling_beta == pytest.approx(0.35) for r in active_mid)
        active_tail = query_macro_exposure_as_of(session, ent_uuid, datetime(2026, 1, 1, tzinfo=UTC))
        assert any(r.rolling_beta == pytest.approx(0.45) for r in active_tail)

    engine = get_engine(test_url)
    with pytest.raises(IntegrityError), engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO macro_rolling_exposures "
                "(exposure_id, entity_id, factor_id, exchange, window_sessions, as_of_date, as_of_utc, "
                "valid_from, valid_to, sample_size, exposure_status, calculation_version, lineage_json) "
                "VALUES (:exp_id, :eid, 'US_10Y_YIELD', 'XNAS', 60, '2025-05-01', '2025-05-01 20:00:00', "
                "'2025-04-01 00:00:00', '2025-08-01 00:00:00', 60, 'COMPUTED', 'phase2_test_v1', '{}')"
            ),
            {"exp_id": str(uuid4()), "eid": eid},
        )

    with pytest.raises(OperationalError, match="ck_pred_run_embargo"), engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO predictive_validation_runs "
                "(run_id, run_name, target_name, horizon_days, model_family, purge_sessions, "
                "embargo_sessions, min_train_events, feature_spec_version, calculation_version, "
                "overall_metrics_json, leakage_audit_passed, leakage_audit_json, status) "
                "VALUES (:rid, 'bad_embargo', 'market_car_t30', 30, 'OLS_LINEAR', 30, 10, 50, "
                "'v1', 'v1', '{}', 0, '{}', 'FAILED')"
            ),
            {"rid": str(uuid4())},
        )

    with session_scope(test_url) as session:
        ent_uuid = UUID(eid)
        pub = datetime(2025, 4, 2, 13, 30, tzinfo=UTC)
        nxt = datetime(2025, 4, 2, 13, 30, tzinfo=UTC)
        flag = ForensicFlagCandidate(
            entity_id=ent_uuid,
            filing_id=None,
            market="US",
            exchange="XNAS",
            rule_id="US_SEC_8K_RESTATEMENT_4_02",
            rule_version="v1.0.0",
            category="RESTATEMENT",
            severity="CRITICAL",
            score=Decimal("1.000000"),
            source_published_at=pub,
            source_timezone="America/New_York",
            published_at_utc=pub,
            next_exec_session_open_utc=nxt,
            reporting_period_end=None,
            source_provider="sec_edgar",
            source_record_id=f"test_idem_{eid}",
            evidence_summary="Idempotency test",
            evidence_json={"item": "4.02"},
            raw_payload_reference="data/raw/test.json",
            payload_sha256="b" * 64,
            retrieved_at_utc=pub,
            detection_status="TRIGGERED",
        )
        upsert_forensic_flags(session, [flag])
        upsert_forensic_flags(session, [flag])
        session.flush()
        rows = query_forensic_flags_as_of(session, ent_uuid, datetime(2025, 4, 3, tzinfo=UTC))
        matched = [r for r in rows if r.source_record_id == f"test_idem_{eid}"]
        assert len(matched) == 1

    with engine.begin() as conn:
        conn.execute(
            text(
                "DELETE FROM macro_rolling_exposures "
                "WHERE calculation_version = 'phase2_test_v1' AND entity_id = :eid"
            ),
            {"eid": eid},
        )
        conn.execute(
            text("DELETE FROM forensic_flags WHERE source_record_id = :src"),
            {"src": f"test_idem_{eid}"},
        )


@pytest.mark.integration
def test_phase2_api_endpoints_live() -> None:
    app = create_app()
    client = TestClient(app)

    for path in ("/api/phase2/overview", "/api/phase2/forensics", "/api/phase2/macro", "/api/phase2/predictive"):
        resp = client.get(path)
        assert resp.status_code == 200
        assert resp.json()["source"] == "mariadb"
