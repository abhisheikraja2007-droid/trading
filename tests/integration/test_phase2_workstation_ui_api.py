from __future__ import annotations

from datetime import UTC, datetime

from bs4 import BeautifulSoup
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from pit_research.api.app import create_app
from pit_research.db.engine import session_scope
from pit_research.db.models import (
    Entity,
    ForensicFlag,
    MacroRollingExposure,
    ValidationExperimentRun,
)


def _client() -> TestClient:
    return TestClient(create_app())


def test_phase2_workstation_dom_disclaimers_and_null_handling() -> None:
    client = _client()
    resp = client.get("/")
    assert resp.status_code == 200
    html = resp.text

    assert "#0B0F17" in html
    assert "#111827" in html
    assert "#06B6D4" in html
    assert "#14B8A6" in html
    assert "#EAB308" in html
    assert "sandbox-demo" not in html
    assert "N/A" in html
    soup = BeautifulSoup(html, "html.parser")
    visible_text = soup.get_text(" ", strip=True).lower()
    assert "not a confirmed legal or accounting finding" in visible_text
    assert "correlation does not establish causation" in visible_text
    assert "not guaranteed future investment returns" in visible_text
    required_ids = (
        "tabBtnForensics",
        "tabBtnMacro",
        "tabBtnPredictive",
        "tabBtnEntityProfile",
        "tabBtnEventStudy",
        "fKpiTotal",
        "fKpiCritical",
        "fKpiHigh",
        "fKpiUs",
        "fKpiIn",
        "fSignalBuckets",
        "fUsInChart",
        "fEntityTimeline",
        "fEvidenceDetail",
        "forensicTbody",
        "mEntity",
        "mFactor",
        "mAsOfSelect",
        "mAsOfDate",
        "mCorrMatrix",
        "macroTbody",
        "mHistoryTbody",
        "pSuiteTbody",
        "pFoldIcChart",
        "pCarCompareChart",
        "pRunSelect",
        "predFoldsTbody",
        "eSelect",
        "eIdentTbody",
        "eCorporateActionsBody",
        "eFilingsTbody",
        "eFlagsTbody",
        "eMacroTbody",
        "eEventsTbody",
    )
    for dom_id in required_ids:
        assert soup.find(id=dom_id) is not None, f"Missing required Phase 2 DOM element #{dom_id}"


def test_phase2_overview_and_forensics_evidence_api_matches_mariadb() -> None:
    client = _client()

    ov_resp = client.get("/api/phase2/overview")
    assert ov_resp.status_code == 200
    ov = ov_resp.json()
    assert ov["source"] == "mariadb"

    with session_scope() as session:
        db_flags = session.execute(select(func.count(ForensicFlag.flag_id))).scalar_one()
        db_roll = session.execute(select(func.count(MacroRollingExposure.exposure_id))).scalar_one()
        db_s3 = session.execute(select(func.count(ValidationExperimentRun.run_id))).scalar_one()
        db_entities = session.execute(select(func.count(Entity.entity_id))).scalar_one()

    assert ov["forensics"]["total_flags"] == db_flags
    assert ov["macro"]["exposure_intervals"] == db_roll
    assert ov["predictive"]["step3_experiment_runs"] == db_s3

    f_resp = client.get("/api/phase2/forensics?market=ALL&page=1&page_size=25")
    assert f_resp.status_code == 200
    f_data = f_resp.json()
    assert f_data["source"] == "mariadb"
    assert f_data["total_flags"] == db_flags
    assert "US" in f_data["summary"]["by_market"]
    assert "IN" in f_data["summary"]["by_market"]
    for bucket_key in (
        "auditor_resignation",
        "accounting_restatement",
        "form4_cluster_selling",
        "rpt_anomalies",
        "promoter_pledge_changes",
        "sebi_enforcement",
        "sbc_dilution",
    ):
        assert bucket_key in f_data["summary"]["signal_buckets"]

    for item in f_data["items"]:
        pub_dt = datetime.fromisoformat(item["published_at_utc"])
        exec_dt = datetime.fromisoformat(item["next_exec_session_open_utc"])
        assert pub_dt <= exec_dt
        assert item["historical_ticker"]

        det_resp = client.get(f"/api/phase2/forensics/{item['flag_id']}")
        assert det_resp.status_code == 200
        det = det_resp.json()
        assert det["flag_id"] == item["flag_id"]
        assert det["source_provider"] == item["source_provider"]
        assert isinstance(det["evidence_json"], dict)
        assert "not a confirmed legal or accounting finding" in det["disclaimer"].lower()
        break

    f_us = client.get("/api/phase2/forensics?market=US&page=1&page_size=15").json()
    assert all(row["market"] == "US" for row in f_us["items"])

    f_in = client.get("/api/phase2/forensics?market=IN&page=1&page_size=15").json()
    assert all(row["market"] == "IN" for row in f_in["items"])

    not_found = client.get("/api/phase2/forensics/00000000-0000-0000-0000-000000000000")
    assert not_found.status_code == 404
    assert db_entities >= 48


def test_phase2_macro_as_of_cutoff_prevents_future_leakage() -> None:
    client = _client()
    latest = client.get("/api/phase2/macro?page=1&page_size=40")
    assert latest.status_code == 200
    latest_data = latest.json()
    assert latest_data["source"] == "mariadb"
    assert len(latest_data["available_as_of_dates"]) >= 1
    assert len(latest_data["factors"]) >= 1
    assert "correlation_matrix" in latest_data

    cutoff_iso = "2025-09-30T23:59:59Z"
    cutoff_dt = datetime(2025, 9, 30, 23, 59, 59, tzinfo=UTC)
    hist_resp = client.get(f"/api/phase2/macro?as_of={cutoff_iso}&page=1&page_size=40")
    assert hist_resp.status_code == 200
    hist_data = hist_resp.json()

    for row in hist_data["items"]:
        asof = datetime.fromisoformat(row["as_of_utc"])
        v_from = datetime.fromisoformat(row["valid_from"])
        v_to = datetime.fromisoformat(row["valid_to"])
        assert asof <= cutoff_dt
        assert v_from <= cutoff_dt < v_to

    for hyp in hist_data["hypotheses"]:
        ev_pub = datetime.fromisoformat(hyp["evidence_published_at_utc"])
        v_from = datetime.fromisoformat(hyp["valid_from"])
        v_to = datetime.fromisoformat(hyp["valid_to"])
        assert ev_pub <= cutoff_dt
        assert v_from <= cutoff_dt < v_to


def test_phase2_predictive_and_entity_research_profile_endpoints() -> None:
    client = _client()

    pred_resp = client.get("/api/phase2/predictive")
    assert pred_resp.status_code == 200
    pred = pred_resp.json()
    assert pred["source"] == "mariadb"
    exps = pred["step3_experiments"]
    assert len(exps) >= 6
    codes = {e["experiment_code"] for e in exps}
    for req_code in ("MODEL_0", "MODEL_1", "MODEL_2", "MODEL_3", "MODEL_4", "MODEL_5"):
        assert req_code in codes

    for exp in exps:
        assert exp["leakage_audit_passed"] is True
        assert exp["embargo_sessions"] >= 5
        for fold in exp["folds"]:
            t_end = datetime.fromisoformat(fold["train_end_utc"])
            te_start = datetime.fromisoformat(fold["test_start_utc"])
            assert t_end < te_start

    ents_resp = client.get("/api/phase2/entities?market=ALL")
    assert ents_resp.status_code == 200
    ents_data = ents_resp.json()
    assert ents_data["source"] == "mariadb"
    assert ents_data["total"] >= 48

    target = next(
        (e for e in ents_data["items"] if e["flag_count"] > 0 and e["event_count"] > 0),
        ents_data["items"][0],
    )
    prof_resp = client.get(f"/api/phase2/entities/{target['entity_id']}")
    assert prof_resp.status_code == 200
    prof = prof_resp.json()
    assert prof["source"] == "mariadb"
    assert prof["identity"]["entity_id"] == target["entity_id"]
    assert len(prof["identifiers"]) >= 1
    assert "event_study" in prof
    assert "predictive_coverage" in prof

    missing_prof = client.get("/api/phase2/entities/00000000-0000-0000-0000-000000000000")
    assert missing_prof.status_code == 404
