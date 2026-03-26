from __future__ import annotations
import json, logging
from typing import Optional
import httpx

logger = logging.getLogger(__name__)

class ApiConnector:
    def fetch_sync(self, url: str, params: Optional[dict] = None,
                   headers: Optional[dict] = None, page_param: Optional[str] = None,
                   max_pages: int = 10) -> list[dict]:
        all_records: list[dict] = []
        page = 1
        while page <= max_pages:
            p = dict(params or {})
            if page_param:
                p[page_param] = page
            resp = httpx.get(url, params=p, headers=headers or {}, timeout=30)
            resp.raise_for_status()
            data = resp.json()
            rows = data if isinstance(data, list) else (
                data.get("data") or data.get("results") or data.get("items") or [data])
            all_records.extend(rows)
            if not page_param or not rows:
                break
            page += 1
        return all_records

    def to_bytes(self, records: list[dict]) -> bytes:
        return json.dumps(records).encode()
