import json

class FileUploadConnector:
    def read(self, raw: bytes, fmt: str) -> bytes:
        if fmt == "parquet":
            return raw
        if fmt == "json":
            data = json.loads(raw)
            return json.dumps(data if isinstance(data, list) else [data]).encode()
        if fmt == "csv":
            return raw
        raise ValueError(f"Unsupported format: {fmt}")
