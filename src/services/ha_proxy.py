import math
from typing import List, Dict, Optional

from pydantic import Field, computed_field

from models import GPUServer
from services.http_session import get_session
from settings import settings


def _clamp(value, minimum, maximum):
    return max(minimum, min(value, maximum))


class GPUServerWeighted(GPUServer):
    latency: int = Field(
        description="The latency of the GPU server health response, in milliseconds.",
    )
    utilization: Dict[int, float] = Field(
        description="The current utilization of all the GPUs on the server"
    )

    @computed_field
    @property
    def weight(self) -> int:
        """
        Calculate the weight that these performance metrics should give to the
        `GPUServer`. Higher weight results in more work being sent to the `GPUServer`.

        * baseline, every GPU in a server gives that server 8 points
        * longer latency deducts points, where 300ms will deduct one full point
        * higher average utilization of all GPUs in a server will deduct points, where
          100% utilized deducts a total of 8 points

        All these settings are parameterized in `settings`
        """

        gpu_count = max(1, int(self.nr_gpus))
        base_weight = settings.LB_BASE_WEIGHT_PER_GPU * gpu_count

        # Latency (always >= 0)
        latency_ms = max(0.0, float(self.latency))
        latency_penalty = (
            settings.LB_LATENCY_PENALTY_SCALE * math.sqrt(
                latency_ms / settings.LB_LATENCY_NORMALIZATION
            )
        )

        # Utilization average in [0,1]
        utilization_values = list(self.utilization.values()) if self.utilization else [0.0]
        utilization_avg = sum(
            _clamp(float(v), 0.0, 1.0)
            for v in utilization_values
        ) / len(utilization_values)

        # Convex penalty: slow drop early, faster drop near 1.0
        utilization_penalty_per_gpu = (
            settings.LB_UTILIZATION_PENALTY_MAX * (
                utilization_avg ** settings.LB_UTILIZATION_EXPONENT
            )
        )

        final_weight = base_weight - latency_penalty - gpu_count * utilization_penalty_per_gpu
        final_weight = _clamp(round(final_weight), 0, settings.LB_MAX_WEIGHT)

        return int(final_weight)


def _get_config_version() -> int:
    response = get_session().get(
        url=settings.LB_DATA_PLANE_URL + "version",
        auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
    )
    response.raise_for_status()
    return int(response.text)


def _create_server_config(
        server: GPUServerWeighted,
        internal_port: Optional[int]=None,
) -> Dict:
    result = {
        "name": server.server_name,
        "address": str(server.public_ipaddr),
        "check": "enabled",
        "weight": server.weight,
    }
    if internal_port is not None:
        result["port"] = server.public_ports[internal_port]
    return result


def _config_backend_servers(
        verb: str,
        backend_name: str,
        servers: List[GPUServerWeighted],
        internal_port: Optional[int]=None,
):
    for server in servers:
        version = _get_config_version()
        response = get_session().request(
            method=verb,
            url=settings.LB_DATA_PLANE_URL + "runtime/servers",
            params={
                "backend": backend_name,
                "version": version,
            },
            auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
            json=_create_server_config(server, internal_port),
        )
        response.raise_for_status()


def _set_backend_servers(
        backend_name: str,
        servers: List[GPUServerWeighted],
        internal_port: int,
):
    _config_backend_servers("POST", backend_name, servers, internal_port)


def _update_backend_servers(
        backend_name: str,
        servers: List[GPUServerWeighted],
        internal_port: int,
):
    _config_backend_servers("PUT", backend_name, servers, internal_port)


def _delete_backend_servers(
        backend_name: str,
        servers: List[GPUServerWeighted],
):
    _config_backend_servers("DELETE", backend_name, servers)


def setup_servers(
        backend_name: str,
        servers: List[GPUServer],
        internal_port: int,
) -> Dict[str, int]:
    """
    Set up the backend to load balance between the given servers.
    Distributes the weight according to the number of GPUs per server.
    Returns the weights that have been set for each of the servers, by their name
    """
    start_metrics = [
        GPUServerWeighted(
            **s.model_dump(),
            latency=0,
            utilization={i:0.0 for i in range(s.nr_gpus)},
        )
        for s in servers
    ]
    _set_backend_servers(backend_name, start_metrics, internal_port)

    return {f"vast-{m.instance_id}":m.weight for m in start_metrics}


def remove_servers(
        backend_name: str,
        servers: List[GPUServer],
):
    for server in servers:
        version = _get_config_version()
        response = get_session().delete(
            url=(
                settings.LB_DATA_PLANE_URL +
                f"runtime/servers/{server.server_name}"
            ),
            params={
                "backend": backend_name,
                "version": version,
            },
            auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
        )
        response.raise_for_status()
