# agents/monitoring_agent.py
from __future__ import annotations
import logging, os
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from agents.models import PipelineStatus

logger = logging.getLogger(__name__)
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


class MonitoringAgent:
    def check(self, dataset_name: str, kafka_topic: str) -> PipelineStatus:
        lag, last_offset = self._get_lag(kafka_topic)
        healthy = lag >= 0 and lag < 100_000
        return PipelineStatus(
            dataset_name=dataset_name, kafka_lag=lag,
            last_committed_offset=last_offset, last_run_ts=None,
            rows_written=0, healthy=healthy,
            errors=[] if healthy else [f"Kafka lag {lag} exceeds threshold or unreachable"],
        )

    def _get_lag(self, topic: str) -> tuple[int, int]:
        try:
            admin = AdminClient({"bootstrap.servers": KAFKA_BROKER})
            consumer = Consumer({"bootstrap.servers": KAFKA_BROKER,
                                  "group.id": f"monitor-{topic}",
                                  "auto.offset.reset": "latest"})
            md = admin.list_topics(topic=topic, timeout=5)
            if topic not in md.topics:
                return 0, 0
            total_lag = 0
            last_offset = 0
            for pid in md.topics[topic].partitions:
                tp = TopicPartition(topic, pid)
                lo, hi = consumer.get_watermark_offsets(tp, timeout=5)
                committed = consumer.committed([tp], timeout=5)[0].offset
                lag = hi - (committed if committed >= 0 else lo)
                total_lag += lag
                last_offset = max(last_offset, hi)
            consumer.close()
            return total_lag, last_offset
        except Exception as exc:
            logger.warning("Kafka lag check failed: %s", exc)
            return -1, -1
