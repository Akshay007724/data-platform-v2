# agents/orchestrator.py
from __future__ import annotations
import asyncio, logging
from agents.models import IngestConfig, AgentContext, PipelineConfig
from agents.schema_agent import SchemaAgent
from agents.ingestion_agent import IngestionAgent
from agents.partitioning_agent import PartitioningAgent
from agents.pipeline_agent import PipelineAgent
from agents.monitoring_agent import MonitoringAgent
from agents.optimization_agent import OptimizationAgent

logger = logging.getLogger(__name__)


class KAgentOrchestrator:
    def __init__(self):
        self.schema     = SchemaAgent()
        self.ingestion  = IngestionAgent()
        self.partition  = PartitioningAgent()
        self.pipeline   = PipelineAgent()
        self.monitor    = MonitoringAgent()
        self.optim      = OptimizationAgent()

    async def initialize(self, config: IngestConfig, sample_bytes: bytes) -> AgentContext:
        """THINK → ACT (parallel) → OBSERVE → DECIDE"""
        ctx = AgentContext(config=config)

        # THINK: validate ingestion plan
        plan = self.ingestion.plan(config)
        logger.info("[IngestionAgent] %s", plan)

        # ACT: schema inference (needed before partitioning)
        loop = asyncio.get_event_loop()
        ctx.schema = await loop.run_in_executor(None, self.schema.infer, config, sample_bytes)
        logger.info("[SchemaAgent] %s", ctx.schema.arrow_schema)

        # ACT: partitioning (parallel-safe after schema)
        ctx.partition = await loop.run_in_executor(None, self.partition.suggest, config, ctx.schema)
        logger.info("[PartitionAgent] %s on %s", ctx.partition.strategy, ctx.partition.columns)

        # DECIDE: assemble PipelineConfig
        topic = self.ingestion.kafka_topic(config.dataset_name)
        tbl = config.dataset_name.lower().replace("-","_").replace(" ","_")
        ctx.pipeline = PipelineConfig(
            dataset_name=config.dataset_name,
            kafka_topic=topic,
            iceberg_table=f"local.raw.{tbl}",
            mode="batch" if config.frequency != "streaming" else "streaming",
            partition_spec=ctx.partition,
            schema=ctx.schema,
        )
        logger.info("[Orchestrator] Ready: %s", ctx.pipeline.iceberg_table)
        return ctx

    async def run_pipeline(self, ctx: AgentContext) -> dict:
        if ctx.pipeline.mode == "streaming":
            return self.pipeline.submit_streaming(ctx.pipeline)
        return self.pipeline.submit_batch(ctx.pipeline)

    def check_health(self, ctx: AgentContext):
        return self.monitor.check(ctx.config.dataset_name, ctx.pipeline.kafka_topic)

    def run_optimization(self, ctx: AgentContext):
        parts = ctx.pipeline.iceberg_table.split(".")
        return self.optim.compact(parts[-2], parts[-1])
