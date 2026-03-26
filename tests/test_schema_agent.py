# tests/test_schema_agent.py
import json
import pytest
from agents.schema_agent import SchemaAgent
from agents.models import IngestConfig, SchemaResult

@pytest.fixture
def csv_bytes():
    return b"id,name,created_at,amount\n1,Alice,2024-01-01,99.5\n2,Bob,2024-01-02,150.0\n"

@pytest.fixture
def json_bytes():
    rows = [{"id": 1, "value": 3.14, "ts": "2024-01-01"}]
    return json.dumps(rows).encode()

def test_infer_csv_schema(csv_bytes):
    agent = SchemaAgent()
    cfg = IngestConfig(source_type="upload", dataset_name="sales", format="csv")
    result = agent.infer(cfg, csv_bytes)
    assert isinstance(result, SchemaResult)
    assert result.inferred is True
    assert "id" in result.arrow_schema

def test_infer_json_schema(json_bytes):
    agent = SchemaAgent()
    cfg = IngestConfig(source_type="upload", dataset_name="events", format="json")
    result = agent.infer(cfg, json_bytes)
    assert "id" in result.arrow_schema

def test_partition_col_selected(csv_bytes):
    agent = SchemaAgent()
    cfg = IngestConfig(source_type="upload", dataset_name="sales", format="csv")
    result = agent.infer(cfg, csv_bytes)
    assert len(result.partition_cols) > 0

def test_user_schema_respected():
    agent = SchemaAgent()
    cfg = IngestConfig(
        source_type="upload", dataset_name="override", format="csv",
        schema={"id": "int64", "name": "string"},
    )
    result = agent.infer(cfg, b"id,name\n1,Alice\n")
    assert result.inferred is False
    assert result.arrow_schema == {"id": "int64", "name": "string"}
