# tests/test_models.py
from agents.models import IngestConfig, SchemaResult, PipelineConfig

def test_ingest_config_defaults():
    cfg = IngestConfig(source_type="upload", dataset_name="test_ds")
    assert cfg.frequency == "batch"
    assert cfg.format == "csv"

def test_schema_result_serializable():
    r = SchemaResult(
        dataset_name="ds",
        arrow_schema={"col1": "int64", "col2": "string"},
        partition_cols=["col1"],
        inferred=True,
    )
    assert r.model_dump()["inferred"] is True
