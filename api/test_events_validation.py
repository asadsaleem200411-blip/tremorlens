from fastapi.testclient import TestClient

from api.main import app


def test_rejects_min_magnitude_above_max():
    response = TestClient(app).get("/api/events?min_magnitude=7&max_magnitude=3")
    assert response.status_code == 422