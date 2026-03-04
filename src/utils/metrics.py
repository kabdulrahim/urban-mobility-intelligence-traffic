"""Execution metrics collection for performance evaluation."""

import time
import json
import os
from dataclasses import dataclass, field, asdict
from typing import List, Optional, Dict, Any

from src.utils.logging import get_logger

logger = get_logger(__name__)


@dataclass
class StageMetric:
    stage_name: str
    start_time: float = 0.0
    end_time: float = 0.0
    duration_seconds: float = 0.0
    input_rows: int = 0
    output_rows: int = 0
    shuffle_bytes_read: int = 0
    shuffle_bytes_written: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)


class MetricsCollector:
    """Collects and persists execution metrics across pipeline stages."""

    def __init__(self, run_id: str, output_dir: str = "output/reports"):
        self.run_id = run_id
        self.output_dir = output_dir
        self.stages: List[StageMetric] = []
        self._active: Optional[StageMetric] = None

    def start_stage(self, name: str, input_rows: int = 0) -> None:
        self._active = StageMetric(
            stage_name=name,
            start_time=time.time(),
            input_rows=input_rows,
        )
        logger.info(f"Stage started: {name}")

    def end_stage(self, output_rows: int = 0, **metadata) -> StageMetric:
        if self._active is None:
            raise RuntimeError("No active stage to end")
        self._active.end_time = time.time()
        self._active.duration_seconds = self._active.end_time - self._active.start_time
        self._active.output_rows = output_rows
        self._active.metadata = metadata
        logger.info(
            f"Stage completed: {self._active.stage_name} "
            f"({self._active.duration_seconds:.2f}s, "
            f"{output_rows} rows)"
        )
        self.stages.append(self._active)
        result = self._active
        self._active = None
        return result

    def get_summary(self) -> Dict[str, Any]:
        total_duration = sum(s.duration_seconds for s in self.stages)
        return {
            "run_id": self.run_id,
            "total_duration_seconds": total_duration,
            "stages": [asdict(s) for s in self.stages],
        }

    def save(self) -> str:
        os.makedirs(self.output_dir, exist_ok=True)
        path = os.path.join(self.output_dir, f"metrics_{self.run_id}.json")
        with open(path, "w") as f:
            json.dump(self.get_summary(), f, indent=2)
        logger.info(f"Metrics saved to {path}")
        return path
