# agents/ingestion_agent.py
from __future__ import annotations
from agents.models import IngestConfig

class IngestionAgent:
    def plan(self, config: IngestConfig) -> dict:
        if config.source_type == "scraping":
            if not config.source_url:
                raise ValueError("source_url required for scraping")
            return {"connector": "scraper", "url": config.source_url}
        if config.source_type == "api":
            if not config.source_url:
                raise ValueError("source_url required for api")
            return {"connector": "api", "url": config.source_url}
        if config.source_type == "upload":
            return {"connector": "upload", "format": config.format}
        raise ValueError(f"Unknown source_type: {config.source_type}")

    def kafka_topic(self, dataset_name: str) -> str:
        return "raw." + dataset_name.lower().replace(" ", "_")
