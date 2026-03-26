# agents/optimization_agent.py
from __future__ import annotations
import logging, os
from pyiceberg.catalog.sql import SqlCatalog

logger = logging.getLogger(__name__)

def _catalog() -> SqlCatalog:
    return SqlCatalog("default", **{
        "uri":                   os.getenv("ICEBERG_CATALOG_URI", "sqlite:////catalog/catalog.db"),
        "warehouse":             "s3://warehouse",
        "s3.endpoint":           os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        "s3.access-key-id":      os.getenv("MINIO_ROOT_USER", "minioadmin"),
        "s3.secret-access-key":  os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
        "s3.path-style-access":  "true",
    })


class OptimizationAgent:
    def compact(self, namespace: str, table_name: str) -> dict:
        try:
            tbl = _catalog().load_table(f"{namespace}.{table_name}")
            result = tbl.rewrite_data_files(
                options={"target-file-size-bytes": str(128 * 1024 * 1024)})
            return {"status": "ok", "result": str(result)}
        except Exception as exc:
            return {"status": "error", "error": str(exc)}

    def expire_snapshots(self, namespace: str, table_name: str,
                         older_than_ms: int = 7 * 24 * 3600 * 1000) -> dict:
        try:
            tbl = _catalog().load_table(f"{namespace}.{table_name}")
            tbl.expire_snapshots().expire_older_than(older_than_ms).commit()
            return {"status": "ok"}
        except Exception as exc:
            return {"status": "error", "error": str(exc)}
