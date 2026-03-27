from fastapi.testclient import TestClient


def test_health_returns_200(test_client):
    response = test_client.get("/health")
    assert response.status_code == 200


def test_health_response_body(test_client):
    response = test_client.get("/health")
    assert response.json() == {"status": "ok"}
