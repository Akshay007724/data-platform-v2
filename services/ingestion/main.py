# services/ingestion/main.py
from __future__ import annotations
import json, logging, os, sys
from typing import Optional

sys.path.insert(0, "/app")

from fastapi import FastAPI, HTTPException, UploadFile, File, Form
from confluent_kafka import Producer
from pydantic import BaseModel

from agents.models import IngestConfig
from agents.schema_agent import SchemaAgent
from agents.ingestion_agent import IngestionAgent
from agents.partitioning_agent import PartitioningAgent
from services.ingestion.connectors.file_upload import FileUploadConnector
from services.ingestion.connectors.api_connector import ApiConnector
from services.ingestion.connectors.scraper import ScraperConnector

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
app = FastAPI(title="Ingestion Service")

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
_producer: Optional[Producer] = None

schema_agent    = SchemaAgent()
ingestion_agent = IngestionAgent()
partition_agent = PartitioningAgent()


def get_producer() -> Producer:
    global _producer
    if _producer is None:
        _producer = Producer({"bootstrap.servers": KAFKA_BROKER,
                               "enable.idempotence": True, "acks": "all"})
    return _producer


def _delivery_report(err, msg):
    if err:
        logger.error("Kafka delivery failed: %s", err)


def _publish(topic: str, data_bytes: bytes, schema_hint: dict):
    producer = get_producer()
    envelope = json.dumps({"schema": schema_hint,
                            "data": data_bytes.decode(errors="replace")})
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
    raw = await file.read()
    config = IngestConfig(source_type="upload", dataset_name=dataset_name, format=format)
    data_bytes = FileUploadConnector().read(raw, fmt=format)
    schema = schema_agent.infer(config, data_bytes)
    partition = partition_agent.suggest(config, schema)
    topic = ingestion_agent.kafka_topic(dataset_name)
    _publish(topic, data_bytes, schema.arrow_schema)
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
    return {"dataset": config.dataset_name, "topic": topic,
            "rows": len(records), "schema": schema.model_dump()}


@app.post("/ingest/scrape")
async def ingest_scrape(req: InitRequest):
    if not req.source_url:
        raise HTTPException(400, "source_url required")
    config = IngestConfig(**req.model_dump())
    conn = ScraperConnector()
    records = conn.scrape(req.source_url)
    data_bytes = conn.to_bytes(records)
    schema = schema_agent.infer(config, data_bytes)
    topic = ingestion_agent.kafka_topic(config.dataset_name)
    _publish(topic, data_bytes, schema.arrow_schema)
    return {"dataset": config.dataset_name, "topic": topic, "rows": len(records)}


@app.get("/health")
async def health():
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("INGESTION_PORT", 8001)))
