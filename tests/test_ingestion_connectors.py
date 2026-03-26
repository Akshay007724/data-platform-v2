# tests/test_ingestion_connectors.py
import json
from unittest.mock import patch, MagicMock
from services.ingestion.connectors.file_upload import FileUploadConnector
from services.ingestion.connectors.api_connector import ApiConnector

def test_csv_upload():
    conn = FileUploadConnector()
    result = conn.read(b"id,name\n1,Alice\n", fmt="csv")
    assert b"Alice" in result

def test_json_upload():
    conn = FileUploadConnector()
    data = json.dumps([{"id": 1}]).encode()
    result = conn.read(data, fmt="json")
    assert b"id" in result

def test_api_fetch():
    conn = ApiConnector()
    fake = [{"id": 1, "price": 100}]
    with patch("httpx.get") as m:
        m.return_value = MagicMock(json=lambda: fake, status_code=200)
        m.return_value.raise_for_status = lambda: None
        result = conn.fetch_sync("http://fake/data", params={})
    assert result == fake
