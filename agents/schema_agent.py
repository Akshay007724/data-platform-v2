from __future__ import annotations
import io
import json
import logging
from typing import Optional
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.json as pa_json
import pyarrow.parquet as pq
from agents.models import IngestConfig, SchemaResult

logger = logging.getLogger(__name__)

_TYPE_MAP: dict[str, str] = {
    "int8": "int32", "int16": "int32", "int32": "int32",
    "int64": "int64", "uint32": "int64", "uint64": "int64",
    "float": "float", "double": "double", "bool": "boolean",
    "string": "string", "large_string": "string",
    "timestamp[us]": "timestamp", "timestamp[ms]": "timestamp",
    "date32": "date", "date64": "date",
}
_TIMESTAMP_HINTS = {"ts", "time", "date", "created", "updated", "at", "dt"}


class SchemaAgent:
    def infer(self, config: IngestConfig, sample: bytes) -> SchemaResult:
        if config.schema:
            return SchemaResult(
                dataset_name=config.dataset_name,
                arrow_schema=config.schema,
                partition_cols=self._pick_partition_cols(config.schema, config.partition_by),
                inferred=False,
            )
        try:
            arrow_schema = self._read_schema(config.format, sample)
            type_map = self._normalize_types(arrow_schema)
        except Exception as exc:
            logger.warning("Schema inference failed: %s", exc)
            first_line = sample.split(b"\n")[0].decode(errors="replace")
            cols = [c.strip() for c in first_line.split(",")]
            type_map = {c: "string" for c in cols}
            return SchemaResult(
                dataset_name=config.dataset_name,
                arrow_schema=type_map,
                partition_cols=self._pick_partition_cols(type_map, config.partition_by),
                inferred=True,
                warnings=["Inference failed; defaulted all columns to string"],
            )
        return SchemaResult(
            dataset_name=config.dataset_name,
            arrow_schema=type_map,
            partition_cols=self._pick_partition_cols(type_map, config.partition_by),
            inferred=True,
        )

    def _read_schema(self, fmt: str, sample: bytes) -> pa.Schema:
        buf = io.BytesIO(sample)
        if fmt == "csv":
            return pa_csv.read_csv(buf).schema
        if fmt == "json":
            rows = json.loads(sample)
            tbl = pa.Table.from_pylist(rows if isinstance(rows, list) else [rows])
            return tbl.schema
        if fmt == "parquet":
            return pq.read_schema(buf)
        raise ValueError(f"Unsupported format: {fmt}")

    def _normalize_types(self, schema: pa.Schema) -> dict[str, str]:
        return {f.name: _TYPE_MAP.get(str(f.type), "string") for f in schema}

    def _pick_partition_cols(self, type_map: dict, user_hint: Optional[str]) -> list[str]:
        if user_hint and user_hint in type_map:
            return [user_hint]
        for col, dtype in type_map.items():
            if dtype in ("timestamp", "date"):
                return [col]
        for col in type_map:
            if any(h in col.lower() for h in _TIMESTAMP_HINTS):
                return [col]
        return [next(iter(type_map))] if type_map else []
