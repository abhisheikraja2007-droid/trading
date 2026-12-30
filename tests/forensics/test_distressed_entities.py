from datetime import UTC, date, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from forensics.india_detectors import (
    FLAG_IN_PROMOTER_PLEDGE_SPIKE,
    FLAG_IN_RPT_EXPOSURE,
    FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE,
    IndiaForensicLiveClient,
    evaluate_promoter_pledge_spikes,
    evaluate_standalone_consolidated_divergence,
    get_step1_india_rules,
    resolve_historical_entity_ticker,
    run_india_step1_detection,
)
from forensics.models import RuleConfigRecord
from forensics.rule_engine import (
    query_step1_flags_as_of,
    sync_step1_rule_versions,
    upsert_step1_forensic_flags,
)
from forensics.us_detectors import (
    FLAG_US_SBC_DILUTION,
    UsEntityContext,
    UsForensicDetector,
)
from pit_research.config import get_settings
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.temporal import ensure_utc
from pit_research.ingestion.base import RawPayloadStore


def _require_test_db() -> str:
    test_url = get_settings().test_database_url
    if not test_url:
        pytest.skip("TEST_DATABASE_URL is not configured.")
    try:
        engine = get_engine(test_url)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except OperationalError as exc:
        pytest.skip(f"Test MariaDB not reachable: {exc}")
    return test_url


def _in_rule(flag_type: str) -> RuleConfigRecord:
    return {r.flag_type: r for r in get_step1_india_rules()}[flag_type]


@pytest.mark.integration
def test_distressed_us_svb_and_frc_live_sec_edgar_and_test_db(tmp_path: Path) -> None:
    test_url = _require_test_db()
    test_engine = get_engine(test_url)
    prod_url = get_settings().database_url
    prod_engine = get_engine(prod_url)

    with prod_engine.connect() as conn:
        svb_row = conn.execute(
            text(
                "SELECT e.entity_id, e.status, e.cik "
                "FROM entities e WHERE e.cik = '0000719739' LIMIT 1"
            )
        ).fetchone()
        frc_row = conn.execute(
            text(
                "SELECT e.entity_id, e.status, e.cik "
                "FROM entities e WHERE e.cik = '0001132979' LIMIT 1"
            )
        ).fetchone()
        assert svb_row is not None and svb_row[1] == "DELISTED"
        assert frc_row is not None and frc_row[1] == "ACQUIRED"

    store = RawPayloadStore(tmp_path)
    detector = UsForensicDetector(
        payload_store=store,
        include_live_feeds=True,
        fetch_documents=True,
        fetch_xbrl=True,
        history_start_date=date(2022, 6, 1),
    )
    as_of = datetime(2023, 6, 1, 0, 0, tzinfo=UTC)
    svb_eid = uuid4()
    frc_eid = uuid4()
    tag = uuid4().hex[:8]

    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "cik, status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES "
                "(:svb_eid, 'EQUITY', 'US', 'SVB FINANCIAL GROUP TEST', 'US', NULL, 'DELISTED', "
                "'test_distressed', :svb_src, 'ref', 'v1'), "
                "(:frc_eid, 'EQUITY', 'US', 'FIRST REPUBLIC BANK TEST', 'US', NULL, 'ACQUIRED', "
                "'test_distressed', :frc_src, 'ref', 'v1')"
            ),
            {
                "svb_eid": str(svb_eid),
                "frc_eid": str(frc_eid),
                "svb_src": f"svb_{tag}",
                "frc_src": f"frc_{tag}",
            },
        )

    try:
        svb_ctx = UsEntityContext(
            entity_id=svb_eid,
            cik="0000719739",
            exchange="XNAS",
            ticker="SIVB",
            legal_name="SVB FINANCIAL GROUP",
        )
        svb_flags, svb_diags = detector.detect_for_entity(
            svb_ctx,
            as_of_utc=as_of,
            include_cleared_sbc=True,
        )
        assert svb_diags == []
        assert len(svb_flags) >= 1
        active_svb = [f for f in svb_flags if f.flag_status == "ACTIVE"]
        assert any(
            f.flag_type == FLAG_US_SBC_DILUTION and f.reporting_period_end == date(2022, 12, 31)
            for f in active_svb
        )
        for flag in svb_flags:
            assert flag.filed_at_utc.tzinfo is not None
            assert flag.next_exec_session_open_utc >= flag.filed_at_utc
            assert len(flag.payload_sha256) == 64

        frc_ctx = UsEntityContext(
            entity_id=frc_eid,
            cik="0001132979",
            exchange="XNYS",
            ticker="FRC",
            legal_name="FIRST REPUBLIC BANK",
        )
        frc_flags, frc_diags = detector.detect_for_entity(
            frc_ctx,
            as_of_utc=as_of,
            include_cleared_sbc=True,
        )
        assert len(frc_flags) == 1
        assert frc_flags[0].flag_type == FLAG_US_SBC_DILUTION
        assert frc_flags[0].flag_status == "INDETERMINATE"
        assert frc_flags[0].metric_value is None
        assert any("404" in str(d.get("xbrl_error", "")) for d in frc_diags)

        with session_scope(test_url) as session:
            sync_step1_rule_versions(session)
            upsert_step1_forensic_flags(session, [*svb_flags, *frc_flags], verified_at_utc=as_of)

            svb_persisted = query_step1_flags_as_of(session, entity_id=svb_eid, as_of_utc=as_of)
            frc_pre_open = query_step1_flags_as_of(session, entity_id=frc_eid, as_of_utc=as_of)
            frc_persisted = query_step1_flags_as_of(
                session,
                entity_id=frc_eid,
                as_of_utc=frc_flags[0].next_exec_session_open_utc,
            )
            assert len(svb_persisted) == len(svb_flags)
            assert frc_pre_open == []
            assert len(frc_persisted) == 1
            assert frc_persisted[0].flag_status == "INDETERMINATE"
            assert frc_persisted[0].metric_value is None
    finally:
        with test_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM forensic_flags WHERE entity_id IN (:s, :f)"),
                {"s": str(svb_eid), "f": str(frc_eid)},
            )
            conn.execute(
                text("DELETE FROM entities WHERE entity_id IN (:s, :f)"),
                {"s": str(svb_eid), "f": str(frc_eid)},
            )


@pytest.mark.integration
def test_distressed_india_dhfl_and_yesbank_live_and_readonly_prod_db(tmp_path: Path) -> None:
    test_url = _require_test_db()
    test_engine = get_engine(test_url)
    prod_url = get_settings().database_url

    with session_scope(prod_url) as prod_session:
        dhfl_row = prod_session.execute(
            text(
                "SELECT e.entity_id, e.status "
                "FROM entities e "
                "JOIN security_identifiers si ON si.entity_id = e.entity_id "
                "WHERE si.ticker = 'DHFL' LIMIT 1"
            )
        ).fetchone()
        yes_row = prod_session.execute(
            text(
                "SELECT e.entity_id, e.status "
                "FROM entities e "
                "JOIN security_identifiers si ON si.entity_id = e.entity_id "
                "WHERE si.ticker = 'YESBANK' LIMIT 1"
            )
        ).fetchone()
        assert dhfl_row is not None and dhfl_row[1] == "DELISTED"
        assert yes_row is not None and yes_row[1] == "RECONSTRUCTED"

        dhfl_id = UUID(str(dhfl_row[0]))
        yes_id = UUID(str(yes_row[0]))
        dhfl_hist_ticker, _ = resolve_historical_entity_ticker(
            prod_session,
            dhfl_id,
            datetime(2019, 6, 1, 12, 0, tzinfo=UTC),
        )
        assert dhfl_hist_ticker == "DHFL"

        db_report = run_india_step1_detection(
            prod_session,
            as_of_utc=datetime(2026, 12, 30, 12, 0, tzinfo=UTC),
            payload_store=RawPayloadStore(tmp_path),
            include_live_feeds=False,
            persist=False,
        )
        yes_db_flags = [f for f in db_report.flags if f.entity_id == yes_id]
        assert len(yes_db_flags) >= 2
        assert all(f.flag_type == FLAG_IN_RPT_EXPOSURE for f in yes_db_flags)
        assert all(f.flag_status == "INDETERMINATE" for f in yes_db_flags)
        assert all(f.metric_value is None for f in yes_db_flags)

    store = RawPayloadStore(tmp_path)
    live_client = IndiaForensicLiveClient(payload_store=store)
    as_of = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    div_rule = _in_rule(FLAG_IN_STANDALONE_CONSOLIDATED_DIVERGENCE)
    pledge_rule = _in_rule(FLAG_IN_PROMOTER_PLEDGE_SPIKE)

    yes_fin = live_client.fetch_financial_results("YESBANK", max_comparision_calls=12, fetch_xbrl=False)
    assert len(yes_fin) >= 50
    yes_div_flags = evaluate_standalone_consolidated_divergence(
        yes_id,
        "XNSE",
        yes_fin,
        div_rule,
        as_of,
    )
    assert any(f.flag_status == "INDETERMINATE" for f in yes_div_flags)

    dhfl_fin = live_client.fetch_financial_results("DHFL", max_comparision_calls=8, fetch_xbrl=False)
    assert len(dhfl_fin) >= 20
    dhfl_div_flags = evaluate_standalone_consolidated_divergence(
        dhfl_id,
        "XNSE",
        dhfl_fin,
        div_rule,
        as_of,
    )
    for flag in [*yes_div_flags, *dhfl_div_flags]:
        assert flag.next_exec_session_open_utc >= flag.filed_at_utc

    dhfl_pledge_obs = live_client.fetch_promoter_pledge_observations("DHFL", max_xbrl_quarters=4)
    assert len(dhfl_pledge_obs) >= 10
    dhfl_pledge_flags = evaluate_promoter_pledge_spikes(
        dhfl_id,
        "XNSE",
        dhfl_pledge_obs,
        pledge_rule,
        as_of,
    )
    assert len(dhfl_pledge_flags) >= 1
    assert any(
        f.flag_status == "ACTIVE"
        and f.severity_level == "CRITICAL"
        and f.evidence.get("pledged_pct_of_promoter_holding") == "100.000000"
        and f.evidence.get("pledged_pct_of_total_shares") is not None
        for f in dhfl_pledge_flags
    )
    for flag in dhfl_pledge_flags:
        assert flag.next_exec_session_open_utc >= flag.filed_at_utc

    sebi_orders = live_client.fetch_sebi_orders()
    assert len(sebi_orders) >= 1

    test_yes_eid = uuid4()
    tag = uuid4().hex[:8]
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO entities (entity_id, entity_type, primary_country, legal_name, country, "
                "isin, status, source_provider, source_record_id, raw_payload_ref, processing_version) "
                "VALUES (:eid, 'EQUITY', 'IN', 'Yes Bank Limited Test', 'IN', 'INE528G01035', "
                "'RECONSTRUCTED', 'test_distressed', :src, 'ref', 'v1')"
            ),
            {"eid": str(test_yes_eid), "src": f"yes_test_{tag}"},
        )

    try:
        remapped_flags = [f.model_copy(update={"entity_id": test_yes_eid}) for f in yes_div_flags]
        with session_scope(test_url) as test_session:
            sync_step1_rule_versions(test_session, get_step1_india_rules())
            upsert_step1_forensic_flags(test_session, remapped_flags, verified_at_utc=as_of)
            persisted = query_step1_flags_as_of(test_session, entity_id=test_yes_eid, as_of_utc=as_of)
            assert len(persisted) == len(remapped_flags)
            for row in persisted:
                assert ensure_utc(row.next_exec_session_open_utc) >= ensure_utc(row.filed_at_utc)
    finally:
        with test_engine.begin() as conn:
            conn.execute(text("DELETE FROM forensic_flags WHERE entity_id = :eid"), {"eid": str(test_yes_eid)})
            conn.execute(text("DELETE FROM entities WHERE entity_id = :eid"), {"eid": str(test_yes_eid)})
