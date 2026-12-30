from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError

from forensics.evidence import (
    EvidenceRef,
    build_provenance_evidence,
    format_evidence_summary,
    register_or_reference_payload,
    sanitize_evidence_details,
    verify_raw_payload_reference,
)
from forensics.models import Step1ForensicFlag
from forensics.rule_engine import (
    STEP1_RULE_CATALOG,
    ForensicRuleRegistry,
    get_default_registry,
    get_step1_default_rules,
    query_step1_flags_as_of,
    sync_step1_rule_versions,
    upsert_step1_forensic_flags,
)
from pit_research.config import get_settings
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.temporal import OPEN_ENDED_VALID_TO, ensure_utc
from pit_research.ingestion.base import RawPayloadStore


def _ensure_test_entity(test_url: str) -> UUID:
    engine = get_engine(test_url)
    with engine.begin() as conn:
        row = conn.execute(text("SELECT entity_id FROM entities LIMIT 1")).fetchone()
        if row is not None:
            return UUID(str(row[0]))
        eid = uuid4()
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES (:eid, 'EQUITY', 'US', 'Forensic Schema Test Corp', 'US', "
                "'ACTIVE', 'test_prov', :src, 'ref', 'v1')"
            ),
            {"eid": str(eid), "src": f"test_{eid}"},
        )
        return eid


def test_step1_rule_catalog_and_registry_configurability() -> None:
    registry = get_default_registry()
    all_rules = get_step1_default_rules()
    assert len(all_rules) == 9
    assert len(STEP1_RULE_CATALOG) == 9

    us_ids = {r.rule_id for r in get_step1_default_rules("US")}
    in_ids = {r.rule_id for r in get_step1_default_rules("IN")}
    assert us_ids == {
        "US_AUDITOR_RESIGNATION",
        "US_ACCOUNTING_RESTATEMENT",
        "US_FORM4_CLUSTER_SELL",
        "US_SBC_DILUTION",
    }
    assert in_ids == {
        "IN_AUDITOR_RESIGNATION",
        "IN_RPT_EXPOSURE",
        "IN_STANDALONE_CONSOLIDATED_DIVERGENCE",
        "IN_PROMOTER_PLEDGE_SPIKE",
        "IN_SEBI_ORDER",
    }

    assert registry.get_parameter("US_FORM4_CLUSTER_SELL", "window_days") == 14
    assert registry.get_parameter("US_FORM4_CLUSTER_SELL", "min_distinct_insiders") == 3
    assert registry.get_parameter("IN_PROMOTER_PLEDGE_SPIKE", "qoq_pledge_increase_pp_threshold") == 5.0
    assert registry.get_parameter("IN_PROMOTER_PLEDGE_SPIKE", "total_pledged_pct_threshold") == 25.0

    custom = registry.with_overrides(
        {
            "IN_PROMOTER_PLEDGE_SPIKE": {
                "threshold_value": Decimal("7.500000"),
                "qoq_pledge_increase_pp_threshold": 7.5,
            }
        }
    )
    assert custom.get_rule("IN_PROMOTER_PLEDGE_SPIKE").threshold_value == Decimal("7.500000")
    assert custom.get_parameter("IN_PROMOTER_PLEDGE_SPIKE", "qoq_pledge_increase_pp_threshold") == 7.5
    assert registry.get_rule("IN_PROMOTER_PLEDGE_SPIKE").threshold_value == Decimal("5.000000")

    ev_active = custom.evaluate_numeric_rule("IN_PROMOTER_PLEDGE_SPIKE", 8.0)
    assert ev_active.flag_status == "ACTIVE"
    assert ev_active.severity_score >= Decimal("75.000000")

    ev_cleared = custom.evaluate_numeric_rule("IN_PROMOTER_PLEDGE_SPIKE", 4.0)
    assert ev_cleared.flag_status == "CLEARED"

    ev_indet = custom.evaluate_numeric_rule(
        "IN_RPT_EXPOSURE",
        None,
        indeterminate_reason="PDF table not machine readable",
    )
    assert ev_indet.flag_status == "INDETERMINATE"
    assert ev_indet.metric_value is None

    r0 = all_rules[0]
    with pytest.raises(ValueError, match="Duplicate forensic rule"):
        ForensicRuleRegistry([r0, r0])

    overlapping = r0.model_copy(
        update={
            "rule_version": "v2.0.0",
            "valid_from": r0.valid_from + timedelta(days=30),
            "valid_to": OPEN_ENDED_VALID_TO,
        }
    )
    with pytest.raises(ValueError, match="Overlapping validity interval"):
        ForensicRuleRegistry([r0, overlapping])


def test_evidence_provenance_rejects_raw_payload_duplication(tmp_path: Path) -> None:
    store = RawPayloadStore(tmp_path)
    raw_path, sha = register_or_reference_payload(
        store,
        "sec_edgar",
        "form4",
        b"<ownershipDocument><issuerCik>0000320193</issuerCik></ownershipDocument>",
        ext="xml",
    )
    verified = verify_raw_payload_reference(raw_path, payload_sha256=sha, verify_file_exists=True)
    assert verified == raw_path

    reused_path, reused_sha = register_or_reference_payload(
        store,
        "sec_edgar",
        "form4",
        existing_ref=raw_path,
        existing_sha256=sha,
    )
    assert reused_path == raw_path
    assert reused_sha == sha

    filed_at = datetime(2025, 5, 1, 20, 30, tzinfo=UTC)
    nxt = datetime(2025, 5, 2, 13, 30, tzinfo=UTC)
    ref = EvidenceRef(
        raw_payload_reference=raw_path,
        payload_sha256=sha,
        source_provider="sec_edgar",
        source_record_id="0000320193-25-000010",
        source_ref="https://www.sec.gov/Archives/edgar/data/320193/000032019325000010/doc.xml",
        filed_at_utc=filed_at,
        source_published_at=filed_at,
        source_timezone="America/New_York",
        next_exec_session_open_utc=nxt,
        source_url="https://www.sec.gov/Archives/edgar/data/320193/000032019325000010/doc.xml",
    )
    bundle = build_provenance_evidence(
        ref,
        details={
            "insider_count": 3,
            "window_days": 14,
            "threshold": Decimal("3.000000"),
        },
    )
    assert bundle["raw_payload_reference"] == raw_path
    assert bundle["payload_sha256"] == sha
    assert bundle["details"]["threshold"] == "3.000000"

    with pytest.raises(ValueError, match="must not duplicate raw payload"):
        sanitize_evidence_details({"raw_xml": "<xml/>"})

    with pytest.raises(ValueError, match="exceeds 4096 chars"):
        sanitize_evidence_details({"excerpt": "x" * 5000})

    with pytest.raises(ValueError, match="never embed raw payload blobs"):
        verify_raw_payload_reference("<html><body>full filing</body></html>")

    with pytest.raises(ValidationError, match="Look-ahead violation"):
        EvidenceRef(
            raw_payload_reference=raw_path,
            payload_sha256=sha,
            source_provider="sec_edgar",
            source_record_id="acc-1",
            source_ref="https://sec.gov/doc",
            filed_at_utc=filed_at,
            source_published_at=filed_at,
            source_timezone="America/New_York",
            next_exec_session_open_utc=filed_at - timedelta(minutes=1),
        )

    summary = format_evidence_summary("US_FORM4_CLUSTER_SELL", ["3 distinct insiders", "14d window"])
    assert summary == "[US_FORM4_CLUSTER_SELL] 3 distinct insiders; 14d window"


@pytest.mark.integration
def test_mariadb_step1_schema_constraints_and_idempotent_upserts(tmp_path: Path) -> None:
    test_url = get_settings().test_database_url
    engine = get_engine(test_url)
    entity_id = _ensure_test_entity(test_url)

    with engine.connect() as conn:
        cols = {
            str(row[0]): str(row[1])
            for row in conn.execute(
                text(
                    "SELECT COLUMN_NAME, COLUMN_TYPE "
                    "FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'forensic_flags'"
                )
            ).fetchall()
        }
        for required_col in (
            "flag_type",
            "severity_score",
            "severity_level",
            "metric_value",
            "threshold_value",
            "metric_unit",
            "filed_at_utc",
            "source_ref",
            "evidence",
            "detector_version",
            "first_detected_at",
            "last_verified_at",
            "flag_status",
        ):
            assert required_col in cols, f"Missing column {required_col}"

        assert cols["filed_at_utc"] == "datetime(6)"
        assert cols["first_detected_at"] == "datetime(6)"
        assert cols["last_verified_at"] == "datetime(6)"

        indexes = {
            str(row[0])
            for row in conn.execute(
                text(
                    "SELECT DISTINCT INDEX_NAME "
                    "FROM information_schema.STATISTICS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'forensic_flags'"
                )
            ).fetchall()
        }
        assert {"ix_ff_entity_time", "ix_ff_market_type", "uq_ff_source_step1"}.issubset(indexes)

        rules_ddl = conn.execute(text("SHOW CREATE TABLE forensic_rule_versions")).fetchone()
        assert rules_ddl is not None
        assert "PERIOD FOR `app_period` (`valid_from`, `valid_to`)" in str(rules_ddl[1])
        assert "uq_forensic_rule_no_overlap" in str(rules_ddl[1])

    store = RawPayloadStore(tmp_path)
    raw_path, sha = store.save_json("sec_edgar", "8k", {"item": "4.01", "classification": "RESIGNATION"})
    src_rec_id = f"step1_schema_test_{uuid4().hex[:12]}"
    t1 = datetime(2025, 6, 2, 12, 0, tzinfo=UTC)
    t2 = datetime(2025, 6, 3, 12, 0, tzinfo=UTC)
    filed_at = datetime(2025, 6, 1, 21, 0, tzinfo=UTC)
    nxt_open = datetime(2025, 6, 2, 13, 30, tzinfo=UTC)

    ref = EvidenceRef(
        raw_payload_reference=raw_path,
        payload_sha256=sha,
        source_provider="sec_edgar",
        source_record_id=src_rec_id,
        source_ref=f"https://www.sec.gov/Archives/edgar/data/1/{src_rec_id}.htm",
        filed_at_utc=filed_at,
        source_published_at=filed_at,
        source_timezone="America/New_York",
        next_exec_session_open_utc=nxt_open,
    )
    evidence_payload = build_provenance_evidence(ref, details={"classification": "RESIGNATION"})

    flag_v1 = Step1ForensicFlag(
        entity_id=entity_id,
        flag_type="US_AUDITOR_RESIGNATION",
        market="US",
        exchange="XNAS",
        rule_id="US_AUDITOR_RESIGNATION",
        rule_version="v1.0.0",
        category="AUDITOR",
        severity_score=Decimal("85.000000"),
        severity_level="HIGH",
        metric_value=None,
        threshold_value=None,
        metric_unit=None,
        filed_at_utc=filed_at,
        source_published_at=filed_at,
        source_timezone="America/New_York",
        next_exec_session_open_utc=nxt_open,
        source_ref=ref.source_ref,
        source_record_id=src_rec_id,
        source_provider="sec_edgar",
        payload_sha256=sha,
        evidence=evidence_payload,
        evidence_summary="[US_AUDITOR_RESIGNATION] Auditor resigned with reportable event",
        flag_status="ACTIVE",
    )

    preexisting_rules: set[str] = set()
    with engine.connect() as conn:
        preexisting_rules = {
            str(r[0])
            for r in conn.execute(
                text("SELECT rule_id FROM forensic_rule_versions WHERE rule_id IN :rids"),
                {"rids": tuple(r.rule_id for r in STEP1_RULE_CATALOG)},
            ).fetchall()
        }

    try:
        with session_scope(test_url) as session:
            synced = sync_step1_rule_versions(session)
            assert synced == 9
            inserted = upsert_step1_forensic_flags(session, [flag_v1], verified_at_utc=t1)
            assert inserted == 1

        with session_scope(test_url) as session:
            before_rows = query_step1_flags_as_of(
                session,
                entity_id=entity_id,
                as_of_utc=nxt_open - timedelta(seconds=1),
                flag_type="US_AUDITOR_RESIGNATION",
            )
            assert all(r.source_record_id != src_rec_id for r in before_rows)

            at_open_rows = query_step1_flags_as_of(
                session,
                entity_id=entity_id,
                as_of_utc=nxt_open,
                flag_type="US_AUDITOR_RESIGNATION",
            )
            matched = [r for r in at_open_rows if r.source_record_id == src_rec_id]
            assert len(matched) == 1
            assert matched[0].metric_value is None
            assert matched[0].threshold_value is None
            assert ensure_utc(matched[0].first_detected_at) == t1
            assert ensure_utc(matched[0].last_verified_at) == t1

            flag_v2 = flag_v1.model_copy(
                update={
                    "severity_score": Decimal("90.000000"),
                    "flag_status": "SUPERSEDED",
                }
            )
            upsert_step1_forensic_flags(session, [flag_v2], verified_at_utc=t2)

        with session_scope(test_url) as session:
            after_rows = [
                r
                for r in query_step1_flags_as_of(
                    session,
                    entity_id=entity_id,
                    as_of_utc=nxt_open,
                    flag_type="US_AUDITOR_RESIGNATION",
                )
                if r.source_record_id == src_rec_id
            ]
            assert len(after_rows) == 1
            assert after_rows[0].flag_status == "SUPERSEDED"
            assert after_rows[0].severity_score == Decimal("90.000000")
            assert ensure_utc(after_rows[0].first_detected_at) == t1
            assert ensure_utc(after_rows[0].last_verified_at) == t2

        with pytest.raises(OperationalError, match="ck_ff_flag_status"), engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO forensic_flags "
                    "(flag_id, entity_id, flag_type, market, exchange, rule_id, rule_version, "
                    "detector_version, category, severity, severity_score, severity_level, "
                    "filed_at_utc, source_published_at, source_timezone, published_at_utc, "
                    "next_exec_session_open_utc, source_provider, source_record_id, source_ref, "
                    "evidence_summary, evidence_json, evidence, raw_payload_reference, "
                    "payload_sha256, flag_status) "
                    "VALUES (:fid, :eid, 'US_AUDITOR_RESIGNATION', 'US', 'XNAS', "
                    "'US_AUDITOR_RESIGNATION', 'v1.0.0', 'step1_v1.0.0', 'AUDITOR', 'HIGH', "
                    "50.0, 'HIGH', '2025-06-01 21:00:00', '2025-06-01 21:00:00', 'America/New_York', "
                    "'2025-06-01 21:00:00', '2025-06-02 13:30:00', 'sec_edgar', :src, 'ref', "
                    "'sum', '{}', '{}', 'ref', :sha, 'INVALID_STATUS')"
                ),
                {"fid": str(uuid4()), "eid": str(entity_id), "src": f"bad_status_{src_rec_id}", "sha": sha},
            )

        with pytest.raises(OperationalError, match="ck_ff_no_lookahead_filed"), engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO forensic_flags "
                    "(flag_id, entity_id, flag_type, market, exchange, rule_id, rule_version, "
                    "detector_version, category, severity, severity_score, severity_level, "
                    "filed_at_utc, source_published_at, source_timezone, published_at_utc, "
                    "next_exec_session_open_utc, source_provider, source_record_id, source_ref, "
                    "evidence_summary, evidence_json, evidence, raw_payload_reference, "
                    "payload_sha256, flag_status) "
                    "VALUES (:fid, :eid, 'US_AUDITOR_RESIGNATION', 'US', 'XNAS', "
                    "'US_AUDITOR_RESIGNATION', 'v1.0.0', 'step1_v1.0.0', 'AUDITOR', 'HIGH', "
                    "50.0, 'HIGH', '2025-06-05 21:00:00', '2025-06-01 21:00:00', 'America/New_York', "
                    "'2025-06-01 21:00:00', '2025-06-02 13:30:00', 'sec_edgar', :src, 'ref', "
                    "'sum', '{}', '{}', 'ref', :sha, 'ACTIVE')"
                ),
                {"fid": str(uuid4()), "eid": str(entity_id), "src": f"lookahead_{src_rec_id}", "sha": sha},
            )

        with pytest.raises(IntegrityError), engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO forensic_flags "
                    "(flag_id, entity_id, flag_type, market, exchange, rule_id, rule_version, "
                    "detector_version, category, severity, severity_score, severity_level, "
                    "filed_at_utc, source_published_at, source_timezone, published_at_utc, "
                    "next_exec_session_open_utc, source_provider, source_record_id, source_ref, "
                    "evidence_summary, evidence_json, evidence, raw_payload_reference, "
                    "payload_sha256, flag_status) "
                    "VALUES (:fid, :eid, 'US_AUDITOR_RESIGNATION', 'US', 'XNAS', "
                    "'US_AUDITOR_RESIGNATION', 'v1.0.0', 'step1_v1.0.0', 'AUDITOR', 'HIGH', "
                    "50.0, 'HIGH', '2025-06-01 21:00:00', '2025-06-01 21:00:00', 'America/New_York', "
                    "'2025-06-01 21:00:00', '2025-06-02 13:30:00', 'sec_edgar', :src, 'ref', "
                    "'sum', '{}', '{}', 'ref', :sha, 'ACTIVE')"
                ),
                {"fid": str(uuid4()), "eid": str(entity_id), "src": src_rec_id, "sha": sha},
            )
    finally:
        with engine.begin() as conn:
            conn.execute(
                text("DELETE FROM forensic_flags WHERE source_record_id = :src"),
                {"src": src_rec_id},
            )
            added_rules = tuple(r.rule_id for r in STEP1_RULE_CATALOG if r.rule_id not in preexisting_rules)
            if added_rules:
                conn.execute(
                    text("DELETE FROM forensic_rule_versions WHERE rule_id IN :rids"),
                    {"rids": added_rules},
                )
