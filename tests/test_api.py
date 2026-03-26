# tests/test_api.py
import sys
sys.path.insert(0, "/Users/ad6/data-platform-v2")
from fastapi.testclient import TestClient
from services.api.main import app

client = TestClient(app)

def test_health():
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"

def test_init():
    r = client.post("/init", json={
        "source_type": "upload", "dataset_name": "test_ds",
        "format": "csv", "frequency": "batch", "volume_gb_day": 1.0,
    })
    assert r.status_code == 200
    assert r.json()["dataset"] == "test_ds"

def test_datasets_list():
    r = client.get("/datasets")
    assert r.status_code == 200
    assert "datasets" in r.json()
