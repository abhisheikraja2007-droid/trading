from bs4 import BeautifulSoup
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from pit_research.api.app import create_app
from pit_research.db.engine import session_scope
from pit_research.db.models import EventStudyResultRecord


def test_dashboard_and_live_mariadb_endpoints() -> None:
    app = create_app()
    client = TestClient(app)

    resp_html = client.get("/")
    assert resp_html.status_code == 200
    assert "#0B0F17" in resp_html.text
    assert "sandbox-demo" not in resp_html.text

    soup = BeautifulSoup(resp_html.text, "html.parser")
    for required_id in (
        "btnMarketMode",
        "btnSectorMode",
        "filterMarket",
        "filterCohort",
        "filterFilingType",
        "filterStatus",
        "filterSearch",
        "distChart",
        "comparisonChart",
        "timelineChart",
        "eventsTbody",
        "eventDetailBody",
        "dqSummaryBadge",
        "btnPrevPage",
        "btnNextPage",
        "tabBtnEventStudy",
        "tabBtnForensics",
        "tabBtnMacro",
        "tabBtnPredictive",
        "forensicTbody",
        "macroTbody",
        "predFoldsTbody",
    ):
        assert soup.find(id=required_id) is not None, f"Missing UI element #{required_id}"

    resp_health = client.get("/health")
    assert resp_health.status_code == 200
    assert resp_health.json()["status"] == "ok"
    assert resp_health.json()["database_connected"] is True

    resp_univ = client.get("/api/universe?as_of=2025-06-01T12:00:00Z&market=US")
    assert resp_univ.status_code == 200
    assert resp_univ.json()["source"] == "mariadb"
    symbols = {m["symbol"] for m in resp_univ.json()["members"]}
    assert "AAPL" in symbols
    assert "META" in symbols

    resp_studies = client.get("/api/event-studies")
    assert resp_studies.status_code == 200
    assert isinstance(resp_studies.json(), list)

    resp_horizon = client.get("/api/event-studies/horizon-results?horizon_days=30&limit=10")
    assert resp_horizon.status_code == 200
    assert isinstance(resp_horizon.json(), list)


def test_event_study_analytics_pagination_filtering_and_detail_matches_db() -> None:
    app = create_app()
    client = TestClient(app)

    resp_all = client.get("/api/event-studies/analytics?page=1&page_size=15")
    assert resp_all.status_code == 200
    data = resp_all.json()
    assert data["source"] == "mariadb"
    assert data["page"] == 1
    assert data["page_size"] == 15
    assert len(data["items"]) <= 15

    with session_scope() as session:
        db_distinct_events = session.execute(
            select(func.count(func.distinct(EventStudyResultRecord.event_id)))
        ).scalar_one()
    assert data["total_events"] == db_distinct_events

    if data["total_pages"] >= 2:
        resp_p2 = client.get("/api/event-studies/analytics?page=2&page_size=15")
        assert resp_p2.status_code == 200
        p2_ids = {i["event_id"] for i in resp_p2.json()["items"]}
        p1_ids = {i["event_id"] for i in data["items"]}
        assert p1_ids.isdisjoint(p2_ids)

    resp_us = client.get("/api/event-studies/analytics?market=US&page=1&page_size=10")
    assert resp_us.status_code == 200
    assert all(item["market"] == "US" for item in resp_us.json()["items"])

    resp_in = client.get("/api/event-studies/analytics?market=IN&cohort=DISTRESSED&page=1&page_size=10")
    assert resp_in.status_code == 200
    assert all(item["market"] == "IN" and item["cohort"] == "DISTRESSED" for item in resp_in.json()["items"])

    resp_empty = client.get("/api/event-studies/analytics?search=__NONEXISTENT_TICKER_XYZ__")
    assert resp_empty.status_code == 200
    assert resp_empty.json()["total_events"] == 0
    assert resp_empty.json()["items"] == []

    if data["items"]:
        sample = data["items"][0]
        ev_id = sample["event_id"]
        resp_detail = client.get(f"/api/event-studies/events/{ev_id}")
        assert resp_detail.status_code == 200
        detail = resp_detail.json()
        assert detail["event_id"] == ev_id
        assert detail["company_name"] == sample["company_name"]
        assert detail["historical_ticker"] == sample["historical_ticker"]
        assert detail["exchange"] == sample["exchange"]
        assert detail["source_timezone"] in ("America/New_York", "Asia/Kolkata")
        assert detail["benchmark_id"] == sample["benchmark_id"]
        assert detail["calculation_version"] == sample["calculation_version"]
        assert "source_provider" in detail["provenance"]
        assert "1" in detail["horizons"] and "5" in detail["horizons"] and "30" in detail["horizons"]

    resp_404 = client.get("/api/event-studies/events/00000000-0000-0000-0000-000000000000")
    assert resp_404.status_code == 404

