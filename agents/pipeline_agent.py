# agents/pipeline_agent.py
from __future__ import annotations
import json, logging, subprocess
from agents.models import PipelineConfig

logger = logging.getLogger(__name__)
_PKGS = ("org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,"
         "org.apache.hadoop:hadoop-aws:3.3.4,"
         "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")


class PipelineAgent:
    def submit_batch(self, cfg: PipelineConfig) -> dict:
        return self._run([
            "spark-submit", "--packages", _PKGS,
            "/app/services/spark/jobs/batch_job.py",
            "--topic", cfg.kafka_topic, "--table", cfg.iceberg_table,
            "--schema", json.dumps(cfg.schema.arrow_schema),
        ], cfg.dataset_name)

    def submit_streaming(self, cfg: PipelineConfig) -> dict:
        return self._run([
            "spark-submit", "--packages", _PKGS,
            "/app/services/spark/jobs/streaming_job.py",
            "--topic", cfg.kafka_topic, "--table", cfg.iceberg_table,
            "--schema", json.dumps(cfg.schema.arrow_schema),
        ], cfg.dataset_name)

    def _run(self, cmd: list, name: str) -> dict:
        logger.info("Submitting spark job: %s", " ".join(cmd))
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        if r.returncode != 0:
            return {"status": "error", "stderr": r.stderr[-2000:]}
        return {"status": "ok", "stdout": r.stdout[-500:]}
