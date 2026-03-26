# services/api/main.py
from __future__ import annotations
import logging, os, sys
from typing import Optional

sys.path.insert(0, "/app")

import duckdb
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from agents.models import IngestConfig, AgentContext, PipelineStatus
from agents.monitoring_agent import MonitoringAgent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
app = FastAPI(title="Data Platform API")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

_contexts: dict[str, AgentContext] = {}
monitor = MonitoringAgent()


class InitRequest(BaseModel):
    source_type: str
    dataset_name: str
    format: str = "csv"
    frequency: str = "batch"
    volume_gb_day: float = 1.0
    source_url: Optional[str] = None
    partition_by: Optional[str] = None
    retention_days: int = 90


class QueryRequest(BaseModel):
    dataset_name: str
    sql: str
    limit: int = 1000


@app.post("/init")
async def init(req: InitRequest):
    config = IngestConfig(**req.model_dump())
    _contexts[config.dataset_name] = AgentContext(config=config)
    return {"dataset": config.dataset_name, "status": "registered"}


@app.post("/query")
async def query(req: QueryRequest):
    safe = req.dataset_name.lower().replace("-","_").replace(" ","_")
    table_path = f"s3://warehouse/raw/{safe}/**/*.parquet"
    try:
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        ep = MINIO_ENDPOINT.replace("http://","").replace("https://","")
        con.execute(f"""
            SET s3_endpoint='{ep}';
            SET s3_access_key_id='{MINIO_ACCESS}';
            SET s3_secret_access_key='{MINIO_SECRET}';
            SET s3_url_style='path';
            SET s3_use_ssl=false;
        """)
        con.execute(f"CREATE VIEW {safe} AS SELECT * FROM read_parquet('{table_path}')")
        sql = req.sql if "limit" in req.sql.lower() else req.sql + f" LIMIT {req.limit}"
        df = con.execute(sql).fetchdf()
        return {"rows": len(df), "data": df.to_dict(orient="records")}
    except Exception as exc:
        raise HTTPException(500, f"Query failed: {exc}")


@app.get("/pipeline/status/{dataset_name}")
async def pipeline_status(dataset_name: str):
    ctx = _contexts.get(dataset_name)
    if not ctx or not ctx.pipeline:
        return PipelineStatus(
            dataset_name=dataset_name, kafka_lag=-1,
            last_committed_offset=-1, last_run_ts=None,
            rows_written=0, healthy=False,
            errors=["Dataset not initialized"],
        )
    return monitor.check(dataset_name, ctx.pipeline.kafka_topic)


@app.get("/datasets")
async def list_datasets():
    return {"datasets": list(_contexts.keys())}


@app.get("/health")
async def health():
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("API_PORT", 8002)))
