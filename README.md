# Data Platform v2

Kubernetes-native batch data engineering platform. Ingest data from files, REST APIs, or scraped web pages → Kafka → Spark → Iceberg tables on MinIO → query via DuckDB.

A **K-Agents orchestrator** handles schema inference, partitioning strategy, pipeline dispatch, monitoring, and Iceberg compaction in a THINK → ACT → DECIDE loop.

```
Source (CSV/JSON/API/Scrape)
        │
        ▼
  Ingestion Service  ──→  Kafka topic (raw.<dataset>)
        │                         │
   SchemaAgent               SparkJob
   PartitionAgent       (batch or streaming)
   IngestionAgent               │
                                ▼
                      Iceberg table on MinIO
                                │
                                ▼
                        API Service (DuckDB)
                                │
                                ▼
                      Frontend Dashboard (port 3000)
```

---

## Prerequisites

- Docker + Docker Compose v2
- Python 3.11+ (for local tests only)
- `make`

---

## Quick Start (Docker Compose)

```bash
# 1. Copy env file
cp .env.example .env

# 2. Start everything (MinIO, Kafka, Ingestion, API, Frontend)
make up

# 3. Wait ~30 seconds for Kafka and MinIO to be healthy, then init buckets
make init-minio

# 4. Open the dashboard
open http://localhost:3000

# API is at http://localhost:8002
# Ingestion is at http://localhost:8001
```

**Stop everything:**
```bash
make down   # stops containers and removes volumes
```

**View logs:**
```bash
make logs
```

---

## Services & Ports

| Service    | Port  | Description                              |
|------------|-------|------------------------------------------|
| Frontend   | 3000  | Dashboard — ingest files, run SQL, monitor pipelines |
| Ingestion  | 8001  | File upload, REST API pull, web scraping |
| API        | 8002  | Dataset registration, DuckDB queries, pipeline status |
| MinIO      | 9000  | S3-compatible object storage (Iceberg warehouse) |
| MinIO UI   | 9001  | MinIO web console (`minioadmin` / `minioadmin123`) |
| Kafka      | 9092  | KRaft broker (no ZooKeeper)              |

---

## Ingesting Data

### Upload a CSV file

```bash
curl -X POST http://localhost:8001/ingest/upload \
  -F "dataset_name=sales" \
  -F "format=csv" \
  -F "file=@/path/to/data.csv"
```

Response includes the inferred schema, chosen partition strategy, and Kafka topic.

### Pull from a REST API

```bash
curl -X POST http://localhost:8001/ingest/api \
  -H "Content-Type: application/json" \
  -d '{
    "source_type": "api",
    "dataset_name": "products",
    "source_url": "https://fakestoreapi.com/products",
    "format": "json"
  }'
```

### Scrape a web page

```bash
curl -X POST http://localhost:8001/ingest/scrape \
  -H "Content-Type: application/json" \
  -d '{
    "source_type": "scraping",
    "dataset_name": "wiki_table",
    "source_url": "https://en.wikipedia.org/wiki/List_of_countries_by_GDP"
  }'
```

---

## Querying Data

### Register a dataset with the API service

```bash
curl -X POST http://localhost:8002/init \
  -H "Content-Type: application/json" \
  -d '{"source_type": "upload", "dataset_name": "sales", "format": "csv"}'
```

### Run a SQL query (DuckDB reads Iceberg parquet from MinIO)

```bash
curl -X POST http://localhost:8002/query \
  -H "Content-Type: application/json" \
  -d '{"dataset_name": "sales", "sql": "SELECT * FROM sales LIMIT 10"}'
```

### Check pipeline health

```bash
curl http://localhost:8002/pipeline/status/sales
```

### List registered datasets

```bash
curl http://localhost:8002/datasets
```

---

## Running Spark Jobs

Spark jobs read from Kafka and write Iceberg tables to MinIO. Submit from inside the spark container:

```bash
# Batch job (reads all offsets, writes Iceberg, exits)
docker compose exec spark spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,\
org.apache.hadoop:hadoop-aws:3.3.4,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /app/jobs/batch_job.py \
  --topic raw.sales \
  --table local.raw.sales \
  --schema '{"id":"int64","name":"string","amount":"double","created_at":"timestamp"}'

# Streaming job (continuous, triggers every 60s)
docker compose exec spark spark-submit \
  --packages ... \
  /app/jobs/streaming_job.py \
  --topic raw.sales \
  --table local.raw.sales \
  --schema '{"id":"int64","name":"string"}' \
  --trigger-secs 60
```

---

## Running Tests

```bash
# Install test deps
pip install pydantic pyarrow httpx beautifulsoup4 fastapi httpx duckdb confluent-kafka

# Run all tests
make test
# or
pytest tests/ -v
```

Expected: **12 tests, all passing.**

```
tests/test_models.py              2 passed
tests/test_schema_agent.py        4 passed
tests/test_ingestion_connectors.py 3 passed
tests/test_api.py                 3 passed
```

---

## Kubernetes (kind)

```bash
# Create a local kind cluster
kind create cluster --name data-platform

# Build and load images
docker build -t data-platform/ingestion:latest ./services/ingestion
docker build -t data-platform/api:latest        ./services/api
docker build -t data-platform/spark:latest      ./services/spark
docker build -t data-platform/frontend:latest   ./services/frontend

kind load docker-image data-platform/ingestion:latest --name data-platform
kind load docker-image data-platform/api:latest        --name data-platform
kind load docker-image data-platform/spark:latest      --name data-platform
kind load docker-image data-platform/frontend:latest   --name data-platform

# Deploy
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/minio/secret.yaml
kubectl apply -f k8s/minio/
kubectl apply -f k8s/kafka/
kubectl apply -f k8s/ingestion/
kubectl apply -f k8s/api/
kubectl apply -f k8s/frontend/

# Check pods
kubectl get pods -n data-platform

# Port-forward the frontend
kubectl port-forward -n data-platform svc/frontend 3000:80
```

---

## Architecture

### K-Agents Orchestrator

The `KAgentOrchestrator` runs a THINK → ACT → DECIDE loop on each new dataset:

1. **THINK** — `IngestionAgent` validates the source config
2. **ACT** — `SchemaAgent` infers column types via PyArrow; `PartitioningAgent` selects time/hash/hybrid strategy
3. **DECIDE** — assembles a `PipelineConfig` (Kafka topic, Iceberg table, partition spec, mode)

```python
from agents.orchestrator import KAgentOrchestrator
from agents.models import IngestConfig

orchestrator = KAgentOrchestrator()
config = IngestConfig(source_type="upload", dataset_name="sales", format="csv")
ctx = await orchestrator.initialize(config, sample_bytes=csv_data)
# ctx.schema       → inferred arrow schema
# ctx.partition    → PartitionSpec(strategy="time", columns=["created_at"])
# ctx.pipeline     → PipelineConfig ready for spark-submit
```

### Partition Strategy

| Condition                           | Strategy |
|-------------------------------------|----------|
| Has timestamp/date column           | `time`   |
| > 10 GB/day + string column         | `hash`   |
| > 5 GB/day + both ts + string cols  | `hybrid` |
| Default                             | `time`   |

### Data Flow

```
CSV/JSON/Parquet upload  ──→  FileUploadConnector
REST API endpoint        ──→  ApiConnector (pagination-aware)
Web page                 ──→  ScraperConnector (table + CSS selector)
        │
        ▼
   SchemaAgent (PyArrow inference)
   PartitioningAgent
        │
        ▼
   Kafka topic: raw.<dataset_name>
   (envelope: {"schema": {...}, "data": "..."})
        │
        ▼
   Spark Batch Job: Kafka → Iceberg (MinIO/S3A)
        │
        ▼
   DuckDB query via API  →  REST response
```

---

## Configuration

All config is in `.env` (copy from `.env.example`):

| Variable                  | Default                          | Description             |
|---------------------------|----------------------------------|-------------------------|
| `MINIO_ROOT_USER`         | `minioadmin`                     | MinIO access key        |
| `MINIO_ROOT_PASSWORD`     | `minioadmin123`                  | MinIO secret key        |
| `MINIO_ENDPOINT`          | `http://minio:9000`              | S3 endpoint             |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092`                     | Kafka broker            |
| `ICEBERG_CATALOG_URI`     | `sqlite:////catalog/catalog.db`  | Iceberg catalog backend |
| `INGESTION_PORT`          | `8001`                           |                         |
| `API_PORT`                | `8002`                           |                         |
| `API_KEY`                 | _(unset)_                        | Enables API key auth when set (see Security) |
| `CORS_ORIGINS`            | `*`                              | Comma-separated allowed origins |

---

## Security Hardening

The following security fixes are applied. Some require manual steps before deploying to production.

### 1. Rotate MinIO Credentials

Default credentials (`minioadmin` / `minioadmin123`) must be changed before any non-local deployment.

**Docker Compose:**
```bash
# Edit .env
MINIO_ROOT_USER=your-access-key
MINIO_ROOT_PASSWORD=your-strong-secret
```

**Kubernetes:**
```bash
# k8s/minio/secret.yaml has CHANGE_ME placeholders — replace before applying
kubectl create secret generic minio-secret \
  --namespace data-platform \
  --from-literal=MINIO_ROOT_USER=your-access-key \
  --from-literal=MINIO_ROOT_PASSWORD=your-strong-secret
```

For production, use [Sealed Secrets](https://github.com/bitnami-labs/sealed-secrets) or an external secrets manager instead of committing values to Git.

---

### 2. Enable API Key Authentication

By default the API is open. Set `API_KEY` to enforce authentication on all endpoints.

```bash
# .env
API_KEY=your-secret-api-key-here
```

All requests must then include the header:
```bash
curl -H "X-API-Key: your-secret-api-key-here" http://localhost:8002/query ...
```

Requests without the correct key receive `401 Unauthorized`.

---

### 3. Restrict CORS Origins

Default CORS allows all origins (`*`). Restrict to your frontend domain in production:

```bash
# .env
CORS_ORIGINS=https://your-dashboard.example.com,https://admin.example.com
```

---

### 4. Persistent Catalog (Kubernetes only)

The Iceberg catalog (SQLite) is stored on a PersistentVolumeClaim (`catalog-pvc`). Create it before deploying the API:

```bash
kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: catalog-pvc
  namespace: data-platform
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
EOF

# Then deploy the API
kubectl apply -f k8s/api/
```

Without this PVC, the API deployment will stay in `Pending`.

---

### 5. Query Safety

- Only `SELECT` statements are accepted by `/query`. Any other SQL verb returns `400 Bad Request`.
- Queries time out after **30 seconds**.
- File uploads are capped at **100 MB**. Larger files return `413 Request Entity Too Large`.
- Dataset names are validated — only alphanumeric characters, `.`, `-`, and `_` are allowed.

---

### 6. Iceberg Partitioning

Spark jobs now create Iceberg tables partitioned by `days(_ingested_at)` automatically. This enables partition pruning on date-range queries without any manual DDL changes.
