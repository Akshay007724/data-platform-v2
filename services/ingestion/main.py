# services/ingestion/main.py
from __future__ import annotations
import base64, io, json, logging, os, re, sys, threading
from typing import Optional

sys.path.insert(0, "/app")

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.json as pa_json
import pyarrow.parquet as pq
from pyarrow.fs import S3FileSystem
from fastapi import FastAPI, HTTPException, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from confluent_kafka import Producer
from pydantic import BaseModel

from agents.models import IngestConfig
from agents.schema_agent import SchemaAgent
from agents.ingestion_agent import IngestionAgent
from agents.partitioning_agent import PartitioningAgent
from connectors.file_upload import FileUploadConnector
from connectors.api_connector import ApiConnector
from connectors.scraper import ScraperConnector

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
app = FastAPI(title="Ingestion Service")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

KAFKA_BROKER   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET   = os.getenv("MINIO_BUCKET", "warehouse")
_producer: Optional[Producer] = None
_producer_lock = threading.Lock()
_DATASET_RE = re.compile(r'^[A-Za-z0-9._-]+$')
_MAX_UPLOAD_BYTES = 100 * 1024 * 1024  # 100 MB

schema_agent    = SchemaAgent()
ingestion_agent = IngestionAgent()
partition_agent = PartitioningAgent()


def get_producer() -> Producer:
    global _producer
    with _producer_lock:
        if _producer is None:
            _producer = Producer({"bootstrap.servers": KAFKA_BROKER,
                                   "enable.idempotence": True, "acks": "all",
                                   "message.max.bytes": 52428800})
    return _producer


def _get_s3() -> S3FileSystem:
    endpoint = MINIO_ENDPOINT.replace("http://", "").replace("https://", "")
    scheme = "https" if MINIO_ENDPOINT.startswith("https") else "http"
    return S3FileSystem(access_key=MINIO_ACCESS, secret_key=MINIO_SECRET,
                        endpoint_override=endpoint, scheme=scheme)


def _write_parquet_to_minio(dataset_name: str, raw: bytes, fmt: str):
    if fmt == "csv":
        table = pa_csv.read_csv(io.BytesIO(raw))
    elif fmt == "json":
        import json as _json
        records = _json.loads(raw)
        if not isinstance(records, list):
            records = [records]
        # Coerce every value to string to avoid mixed-type failures from scraped data
        clean = [{k: str(v) if v is not None else "" for k, v in r.items()} for r in records]
        ndjson = b"\n".join(_json.dumps(r).encode() for r in clean)
        table = pa_json.read_json(io.BytesIO(ndjson))
    elif fmt == "parquet":
        table = pq.read_table(io.BytesIO(raw))
    else:
        raise ValueError(f"Unsupported format: {fmt}")
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    s3 = _get_s3()
    path = f"{MINIO_BUCKET}/raw/{dataset_name}/part-0.parquet"
    with s3.open_output_stream(path) as f:
        f.write(buf.getvalue())
    logger.info("Wrote parquet to s3://%s", path)


def _delivery_report(err, msg):
    if err:
        logger.error("Kafka delivery failed: %s", err)


def _publish(topic: str, data_bytes: bytes, schema_hint: dict):
    producer = get_producer()
    envelope = json.dumps({"schema": schema_hint,
                            "data": base64.b64encode(data_bytes).decode("ascii")})
    producer.produce(topic, key=topic, value=envelope.encode(), callback=_delivery_report)
    producer.flush()


class InitRequest(BaseModel):
    source_type: str
    dataset_name: str
    format: str = "csv"
    frequency: str = "batch"
    volume_gb_day: float = 1.0
    source_url: Optional[str] = None
    partition_by: Optional[str] = None
    retention_days: int = 90


@app.post("/init")
async def init_dataset(req: InitRequest):
    config = IngestConfig(**req.model_dump())
    plan = ingestion_agent.plan(config)
    topic = ingestion_agent.kafka_topic(config.dataset_name)
    return {"dataset": config.dataset_name, "topic": topic,
            "connector": plan["connector"], "status": "initialized"}


@app.post("/ingest/upload")
async def ingest_upload(dataset_name: str = Form(...), format: str = Form("csv"),
                         file: UploadFile = File(...)):
    if not _DATASET_RE.match(dataset_name):
        raise HTTPException(400, "dataset_name may only contain alphanumeric, '.', '-', '_' characters")
    raw = await file.read()
    if len(raw) > _MAX_UPLOAD_BYTES:
        raise HTTPException(413, "File exceeds 100 MB limit")
    config = IngestConfig(source_type="upload", dataset_name=dataset_name, format=format)
    data_bytes = FileUploadConnector().read(raw, fmt=format)
    schema = schema_agent.infer(config, data_bytes)
    partition = partition_agent.suggest(config, schema)
    topic = ingestion_agent.kafka_topic(dataset_name)
    _publish(topic, data_bytes, schema.arrow_schema)
    _write_parquet_to_minio(dataset_name, raw, format)
    return {"dataset": dataset_name, "topic": topic,
            "schema": schema.model_dump(), "partition": partition.model_dump(),
            "bytes_sent": len(data_bytes)}


@app.post("/ingest/api")
async def ingest_api(req: InitRequest):
    config = IngestConfig(**req.model_dump())
    records = ApiConnector().fetch_sync(req.source_url)
    data_bytes = ApiConnector().to_bytes(records)
    schema = schema_agent.infer(config, data_bytes)
    topic = ingestion_agent.kafka_topic(config.dataset_name)
    _publish(topic, data_bytes, schema.arrow_schema)
    _write_parquet_to_minio(config.dataset_name, data_bytes, "json")
    return {"dataset": config.dataset_name, "topic": topic,
            "rows": len(records), "schema": schema.model_dump()}


@app.post("/ingest/scrape")
async def ingest_scrape(req: InitRequest):
    if not req.source_url:
        raise HTTPException(400, "source_url required")
    url = req.source_url.strip()
    if not url.startswith("http://") and not url.startswith("https://"):
        url = "https://" + url
    try:
        config = IngestConfig(**req.model_dump())
        conn = ScraperConnector()
        records = conn.scrape(url)
        if not records:
            raise HTTPException(422, f"No data found at {url} — page may have no tables or paragraphs")
        data_bytes = conn.to_bytes(records)
        schema = schema_agent.infer(config, data_bytes)
        topic = ingestion_agent.kafka_topic(config.dataset_name)
        _publish(topic, data_bytes, schema.arrow_schema)
        _write_parquet_to_minio(config.dataset_name, data_bytes, "json")
        return {"dataset": config.dataset_name, "topic": topic, "rows": len(records)}
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Scrape failed for %s", url)
        raise HTTPException(500, f"Scrape failed: {exc}")


@app.get("/health")
async def health():
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("INGESTION_PORT", 8001)))
