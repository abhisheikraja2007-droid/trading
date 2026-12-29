from fastapi.testclient import TestClient

from pit_research.api.app import create_app


def test_dashboard_and_live_mariadb_endpoints() -> None:
    app = create_app()
    client = TestClient(app)

    resp_html = client.get("/")
    assert resp_html.status_code == 200
    assert "#0B0F17" in resp_html.text
    assert "sandbox-demo" not in resp_html.text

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
