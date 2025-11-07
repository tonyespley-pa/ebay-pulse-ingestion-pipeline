import math
from typing import List, Dict

from pydantic import BaseModel, Field, computed_field

from models import GPUServer


def _clamp(value, minimum, maximum):
    return max(minimum, min(value, maximum))


class GPUServerPerformanceResult(BaseModel):
    server: GPUServer = Field(
        description="Server that these performance results refer to",
    )
    latency: int = Field(
        description="The latency of the GPU server health response, in milliseconds.",
    )
    utilization: Dict[int, float] = Field(
        description="The current utilization of all the GPUs on the server"
    )

    @computed_field
    def weight(self) -> int:
        # Tunable constants
        MAX_WEIGHT = 256
        BASE_WEIGHT_PER_GPU = 8

        LATENCY_NORMALIZATION = 300.0  # latency (ms) considered "high"
        LATENCY_PENALTY_SCALE = 1.0  # increase to penalize latency more

        UTILIZATION_PENALTY_MAX = 8.0  # penalty per GPU at utilization = 1.0
        UTILIZATION_EXPONENT = 2.0  # >1 means slow drop early, steep drop near 1.0

        gpu_count = max(1, int(self.server.nr_gpus))
        base_weight = BASE_WEIGHT_PER_GPU * gpu_count

        # Latency (always >= 0)
        latency_ms = max(0.0, float(self.latency))
        latency_penalty = LATENCY_PENALTY_SCALE * math.sqrt(latency_ms / LATENCY_NORMALIZATION)

        # Utilization average in [0,1]
        utilization_values = list(self.utilization.values()) if self.utilization else [0.0]
        utilization_avg = sum(
            _clamp(float(v), 0.0, 1.0)
            for v in utilization_values
        ) / len(utilization_values)

        # Convex penalty: slow drop early, faster drop near 1.0
        utilization_penalty_per_gpu = UTILIZATION_PENALTY_MAX * (
                    utilization_avg ** UTILIZATION_EXPONENT)

        final_weight = base_weight - latency_penalty - gpu_count * utilization_penalty_per_gpu
        final_weight = _clamp(round(final_weight), 0, MAX_WEIGHT)

        return int(final_weight)



def calculate_weights(performance_results) -> List[int]:



def setup_servers(servers: List[GPUServer]):
    """
    Set up the backend to load balance between the given servers.
    Distributes the weight according to the number of GPUs per server.
    """
    weights = [min(256, 8 * s.nr_gpus) for s in servers]
    pass


def update_weights(servers: List[GPUServer]):