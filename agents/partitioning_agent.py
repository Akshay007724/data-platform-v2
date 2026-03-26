from __future__ import annotations
from agents.models import SchemaResult, PartitionSpec, IngestConfig


class PartitioningAgent:
    def suggest(self, config: IngestConfig, schema: SchemaResult) -> PartitionSpec:
        ts_cols = [c for c, t in schema.arrow_schema.items() if t in ("timestamp", "date")]
        str_cols = [c for c, t in schema.arrow_schema.items()
                    if t == "string" and c.lower() not in ("description", "notes", "text")]

        if ts_cols:
            return PartitionSpec(
                strategy="time", columns=[ts_cols[0]],
                rationale=f"Time partitioning on '{ts_cols[0]}' enables partition pruning for date-range queries.",
            )
        if config.volume_gb_day > 10 and str_cols:
            return PartitionSpec(
                strategy="hash", columns=[str_cols[0]],
                bucket_count=self._buckets(config.volume_gb_day),
                rationale=f"Hash on '{str_cols[0]}' distributes {config.volume_gb_day}GB/day evenly.",
            )
        if ts_cols and str_cols and config.volume_gb_day > 5:
            return PartitionSpec(
                strategy="hybrid", columns=[ts_cols[0], str_cols[0]],
                bucket_count=self._buckets(config.volume_gb_day),
                rationale="Hybrid: time-bucket for pruning + hash for even distribution.",
            )
        return PartitionSpec(
            strategy="time", columns=schema.partition_cols,
            rationale="Default time-based partitioning on inferred partition column.",
        )

    def _buckets(self, gb_per_day: float) -> int:
        return max(4, int(gb_per_day * 4))
