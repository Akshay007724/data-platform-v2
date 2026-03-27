# services/api/main.py
from __future__ import annotations
import asyncio, logging, os, sys, threading
from concurrent.futures import ThreadPoolExecutor

_llm_executor = ThreadPoolExecutor(max_workers=2)
from typing import Optional

sys.path.insert(0, "/app")

import duckdb
from fastapi import FastAPI, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from pyarrow.fs import S3FileSystem as _ArrowS3, FileSelector as _FS, FileType as _FT
from pydantic import BaseModel

from agents.models import IngestConfig, AgentContext, PipelineStatus
from agents.monitoring_agent import MonitoringAgent
from agents.llm_agent import LLMAgent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
app = FastAPI(title="Data Platform API")
_ALLOWED_ORIGINS = [o for o in os.getenv("CORS_ORIGINS", "").split(",") if o] or ["*"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_ALLOWED_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET   = os.getenv("MINIO_BUCKET", "warehouse")
API_KEY        = os.getenv("API_KEY", "")

_contexts: dict[str, AgentContext] = {}
monitor = MonitoringAgent()

_db_lock = threading.RLock()  # reentrant — _s3_con() is called inside lock-holding callers
_shared_con: Optional[duckdb.DuckDBPyConnection] = None


def _s3_con() -> duckdb.DuckDBPyConnection:
    global _shared_con
    with _db_lock:
        if _shared_con is None:
            _shared_con = duckdb.connect()
            _shared_con.execute("INSTALL httpfs; LOAD httpfs;")
            ep = MINIO_ENDPOINT.replace("http://", "").replace("https://", "")
            _shared_con.execute(f"""
                SET s3_endpoint='{ep}';
                SET s3_access_key_id='{MINIO_ACCESS}';
                SET s3_secret_access_key='{MINIO_SECRET}';
                SET s3_url_style='path';
                SET s3_use_ssl=false;
            """)
        return _shared_con


def _check_api_key(x_api_key: Optional[str]):
    if API_KEY and x_api_key != API_KEY:
        raise HTTPException(401, "Invalid or missing API key")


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


class LLMRequest(BaseModel):
    dataset_name: str

class LLMAskRequest(BaseModel):
    dataset_name: str
    question: str

class VisualizeRequest(BaseModel):
    dataset_name: str
    question: str


@app.post("/init")
async def init(req: InitRequest):
    config = IngestConfig(**req.model_dump())
    _contexts[config.dataset_name] = AgentContext(config=config)
    return {"dataset": config.dataset_name, "status": "registered"}


@app.post("/query")
async def query(req: QueryRequest, x_api_key: Optional[str] = Header(default=None)):
    _check_api_key(x_api_key)
    stripped = req.sql.strip().lstrip("(").lstrip()
    if not stripped.upper().startswith("SELECT"):
        raise HTTPException(400, "Only SELECT queries are allowed")
    safe = req.dataset_name.lower().replace("-", "_").replace(" ", "_")
    table_path = f"s3://{MINIO_BUCKET}/raw/{safe}/**/*.parquet"
    try:
        with _db_lock:
            con = _s3_con()
            con.execute(f"CREATE OR REPLACE VIEW {safe} AS SELECT * FROM read_parquet('{table_path}')")
            sql = req.sql if "limit" in req.sql.lower() else req.sql + f" LIMIT {req.limit}"
            df = con.execute(sql).fetchdf()
        return {"rows": len(df), "data": df.to_dict(orient="records")}
    except Exception as exc:
        raise HTTPException(500, f"Query failed: {exc}")


@app.get("/datasets/discover")
async def discover_datasets():
    """List all datasets available in MinIO + in-memory context."""
    ep = MINIO_ENDPOINT.replace("http://", "").replace("https://", "")
    scheme = "https" if MINIO_ENDPOINT.startswith("https") else "http"
    try:
        s3 = _ArrowS3(access_key=MINIO_ACCESS, secret_key=MINIO_SECRET,
                      endpoint_override=ep, scheme=scheme)
        entries = s3.get_file_info(_FS(f"{MINIO_BUCKET}/raw/", recursive=False))
        minio_ds = [e.base_name for e in entries if e.type == _FT.Directory]
    except Exception as ex:
        logger.warning("MinIO discovery failed: %s", ex)
        minio_ds = []
    return {"datasets": sorted(set(minio_ds + list(_contexts.keys())))}


@app.get("/schema/{dataset_name}")
async def get_schema(dataset_name: str, x_api_key: Optional[str] = Header(default=None)):
    _check_api_key(x_api_key)
    safe = dataset_name.lower().replace("-", "_").replace(" ", "_")
    table_path = f"s3://{MINIO_BUCKET}/raw/{safe}/**/*.parquet"
    try:
        with _db_lock:
            con = _s3_con()
            con.execute(f"CREATE OR REPLACE VIEW {safe} AS SELECT * FROM read_parquet('{table_path}')")
            desc = con.execute(f"DESCRIBE {safe}").fetchall()
        cols = [{"name": r[0], "type": r[1]} for r in desc]
        return {"dataset": dataset_name, "columns": cols}
    except Exception as exc:
        raise HTTPException(500, f"Schema failed: {exc}")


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


def _fetch_schema_and_sample(dataset_name: str):
    safe = dataset_name.lower().replace("-", "_").replace(" ", "_")
    table_path = f"s3://{MINIO_BUCKET}/raw/{safe}/**/*.parquet"
    with _db_lock:
        con = _s3_con()
        con.execute(f"CREATE OR REPLACE VIEW {safe} AS SELECT * FROM read_parquet('{table_path}')")
        desc = con.execute(f"DESCRIBE {safe}").fetchall()
        cols = [{"name": r[0], "type": r[1]} for r in desc]
        rows = con.execute(f"SELECT * FROM {safe} LIMIT 5").fetchdf().to_dict(orient="records")
    return cols, rows


@app.post("/llm/describe")
async def llm_describe(req: LLMRequest, x_api_key: Optional[str] = Header(default=None)):
    _check_api_key(x_api_key)
    try:
        cols, rows = _fetch_schema_and_sample(req.dataset_name)
    except Exception as exc:
        raise HTTPException(500, f"Schema fetch failed: {exc}")
    agent = LLMAgent()
    loop = asyncio.get_event_loop()
    description = await loop.run_in_executor(_llm_executor, lambda: agent.describe(req.dataset_name, cols, rows, len(rows)))
    return {"dataset": req.dataset_name, "description": description, "model": agent.model}


@app.post("/llm/ask")
async def llm_ask(req: LLMAskRequest, x_api_key: Optional[str] = Header(default=None)):
    _check_api_key(x_api_key)
    try:
        cols, rows = _fetch_schema_and_sample(req.dataset_name)
    except Exception as exc:
        raise HTTPException(500, f"Schema fetch failed: {exc}")
    agent = LLMAgent()
    loop = asyncio.get_event_loop()
    answer = await loop.run_in_executor(_llm_executor, lambda: agent.ask(req.dataset_name, cols, rows, len(rows), req.question))
    return {"dataset": req.dataset_name, "question": req.question, "answer": answer, "model": agent.model}


@app.post("/llm/visualize")
async def llm_visualize(req: VisualizeRequest, x_api_key: Optional[str] = Header(default=None)):
    _check_api_key(x_api_key)
    try:
        cols, sample_rows = _fetch_schema_and_sample(req.dataset_name)
    except Exception as exc:
        raise HTTPException(500, f"Schema fetch failed: {exc}")

    agent = LLMAgent()
    loop = asyncio.get_event_loop()

    # Step 1: generate SQL
    sql = await loop.run_in_executor(
        _llm_executor,
        lambda: agent.generate_sql(req.dataset_name, cols, req.question)
    )

    # Validate SQL
    if not sql.strip().lstrip("(").upper().startswith("SELECT"):
        return {"error": f"SQL failed: LLM did not return a SELECT query", "sql": sql, "question": req.question}

    # Step 2: execute SQL
    safe = req.dataset_name.lower().replace("-", "_").replace(" ", "_")
    table_path = f"s3://{MINIO_BUCKET}/raw/{safe}/**/*.parquet"
    try:
        with _db_lock:
            con = _s3_con()
            con.execute(f"CREATE OR REPLACE VIEW {safe} AS SELECT * FROM read_parquet('{table_path}')")
            df = con.execute(sql).fetchdf()
    except Exception as exc:
        return {"error": f"SQL failed: {exc}", "sql": sql, "question": req.question}

    result_rows = df.to_dict(orient="records")
    result_columns = [{"name": col, "type": str(df[col].dtype)} for col in df.columns]

    # Step 3: recommend chart
    chart = await loop.run_in_executor(
        _llm_executor,
        lambda: agent.recommend_chart(req.question, result_columns, result_rows[:5])
    )

    return {
        "question": req.question,
        "sql": sql,
        "chart": chart,
        "data": result_rows[:500],
        "rows": len(result_rows),
        "model": agent.model,
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("API_PORT", 8002)))
