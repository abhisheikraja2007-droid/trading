from fastapi.testclient import TestClient

from pit_research.api.app import create_app


def test_dashboard_and_sandbox_endpoints() -> None:
    app = create_app()
    client = TestClient(app)

    resp_html = client.get("/")
    assert resp_html.status_code == 200
    assert "#0B0F17" in resp_html.text
    assert "PiT Financial Data Foundation" in resp_html.text

    resp_health = client.get("/health")
    assert resp_health.status_code == 200
    assert resp_health.json()["status"] == "ok"

    resp_univ_2020 = client.get("/api/universe?as_of=2020-06-01T12:00:00Z&market=US")
    assert resp_univ_2020.status_code == 200
    symbols_2020 = {m["symbol"] for m in resp_univ_2020.json()["members"]}
    assert "FB" in symbols_2020
    assert "TWTR" in symbols_2020
    assert "SIVB" in symbols_2020
    assert "META" not in symbols_2020

    resp_demo = client.get("/api/event-studies/sandbox-demo")
    assert resp_demo.status_code == 200
    demo = resp_demo.json()
    assert demo["n_events_valid"] == 3
    assert len(demo["daily_aggregates"]) == 11
    assert demo["summary_stats"]["t0_mean_ar"] > 0.02
