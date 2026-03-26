from __future__ import annotations
import json, logging
from typing import Optional
import httpx
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

class ScraperConnector:
    def scrape(self, url: str, css_selector: Optional[str] = None) -> list[dict]:
        resp = httpx.get(url, timeout=30, follow_redirects=True,
                         headers={"User-Agent": "DataPlatformBot/1.0"})
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")
        if css_selector:
            elements = soup.select(css_selector)
            return [{"text": el.get_text(strip=True)} for el in elements]
        tables = soup.find_all("table")
        if tables:
            return self._parse_table(tables[0])
        return [{"text": p.get_text(strip=True)} for p in soup.find_all("p") if p.get_text(strip=True)]

    def _parse_table(self, table) -> list[dict]:
        rows = table.find_all("tr")
        if not rows:
            return []
        headers = [th.get_text(strip=True) for th in rows[0].find_all(["th", "td"])]
        records = []
        for row in rows[1:]:
            cells = [td.get_text(strip=True) for td in row.find_all("td")]
            if len(cells) == len(headers):
                records.append(dict(zip(headers, cells)))
        return records

    def to_bytes(self, records: list[dict]) -> bytes:
        return json.dumps(records).encode()
