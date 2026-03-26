from __future__ import annotations
from typing import Literal, Optional
from pydantic import BaseModel


class IngestConfig(BaseModel):
    source_type: Literal["scraping", "upload", "api"]
    dataset_name: str
    format: Literal["csv", "json", "parquet"] = "csv"
    frequency: Literal["batch", "streaming", "hybrid"] = "batch"
    volume_gb_day: float = 1.0
    schema: Optional[dict] = None
    partition_by: Optional[str] = None
    retention_days: int = 90
    source_url: Optional[str] = None
    source_path: Optional[str] = None


class SchemaResult(BaseModel):
    dataset_name: str
    arrow_schema: dict[str, str]
    partition_cols: list[str]
    inferred: bool
    warnings: list[str] = []


class PartitionSpec(BaseModel):
    strategy: Literal["time", "hash", "hybrid"]
    columns: list[str]
    bucket_count: Optional[int] = None
    rationale: str


class PipelineConfig(BaseModel):
    dataset_name: str
    kafka_topic: str
    iceberg_table: str
    mode: Literal["batch", "streaming"]
    partition_spec: PartitionSpec
    schema: SchemaResult
    checkpoint_path: str = "s3a://warehouse/checkpoints"


class PipelineStatus(BaseModel):
    dataset_name: str
    kafka_lag: int
    last_committed_offset: int
    last_run_ts: Optional[str]
    rows_written: int
    errors: list[str] = []
    healthy: bool


class AgentContext(BaseModel):
    config: IngestConfig
    schema: Optional[SchemaResult] = None
    partition: Optional[PartitionSpec] = None
    pipeline: Optional[PipelineConfig] = None
    status: Optional[PipelineStatus] = None
