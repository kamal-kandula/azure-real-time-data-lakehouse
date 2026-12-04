from fastapi.testclient import TestClient
from azure_real_time_data_lakehouse.api import app

client = TestClient(app)


def test_health_endpoint():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_analyze_endpoint_returns_domain_result():
    response = client.post("/analyze", json={"records": [{"event_id":"order-1","source":"orders","event_time":"2026-12-01T10:00:00Z","value":1},{"event_id":"order-1","source":"orders","event_time":"2026-12-01T11:00:00Z","value":2}]})
    assert response.status_code == 200
    assert "result" in response.json()
    assert response.json()["result"] is not None


def test_invalid_payload_returns_422():
    response = client.post("/analyze", json={"records": "not-a-list"})
    assert response.status_code == 422


def test_blob_ingest_endpoint_calls_storage_adapter(monkeypatch):
    from azure_real_time_data_lakehouse import api

    monkeypatch.setattr(api, "write_events_to_blob", lambda records, container, prefix: {
        "record_count": len(records), "container": container, "prefix": prefix
    })
    response = client.post("/ingest/blob", json={
        "records": [{"event_id":"e1","source":"web","event_time":"2026-12-01T10:00:00Z"}],
        "container_name": "events",
        "prefix": "raw/events",
    })
    assert response.status_code == 200
    assert response.json()["record_count"] == 1
