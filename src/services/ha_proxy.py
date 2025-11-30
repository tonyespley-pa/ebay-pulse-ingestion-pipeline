import math
import time
from http.client import responses
from typing import List, Dict

import requests
from loguru import logger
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
        latency_penalty = settings.LB_LATENCY_PENALTY_SCALE * math.sqrt(
            latency_ms / settings.LB_LATENCY_NORMALIZATION
        )

        # Utilization average in [0,1]
        utilization_values = (
            list(self.utilization.values()) if self.utilization else [0.0]
        )
        utilization_avg = sum(
            _clamp(float(v), 0.0, 1.0) for v in utilization_values
        ) / len(utilization_values)

        # Convex penalty: slow drop early, faster drop near 1.0
        utilization_penalty_per_gpu = settings.LB_UTILIZATION_PENALTY_MAX * (
            utilization_avg**settings.LB_UTILIZATION_EXPONENT
        )

        final_weight = (
            base_weight - latency_penalty - gpu_count * utilization_penalty_per_gpu
        )
        final_weight = _clamp(round(final_weight), 0, settings.LB_MAX_WEIGHT)

        return int(final_weight)


def _get_version() -> int:
    response = get_session().get(
        url=settings.LB_DATA_PLANE_URL + "configuration/version",
        auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
    )
    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as e:
        logger.error(e.response.text)
        raise

    version = response.json()
    logger.debug(
        "Retrieved config version number {version}",
        version=version,
    )
    return version


def _clear_backend(backend_name: str):
    """Remove all servers from a backend"""
    version = _get_version()

    # Get existing servers
    response = get_session().get(
        url=settings.LB_DATA_PLANE_URL + f"configuration/backends/{backend_name}/servers",
        params={"version": version},
        auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
    )
    response.raise_for_status()
    existing_servers = response.json()

    # Delete each server
    for i, server in enumerate(existing_servers):
        version = _get_version()
        force_reload = (i == len(existing_servers) - 1)

        response = get_session().delete(
            url=settings.LB_DATA_PLANE_URL + f"configuration/backends/{backend_name}/servers/{server['name']}",
            params={"version": version, "force_reload": force_reload},
            auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
        )
        response.raise_for_status()

    logger.info(
        "Cleared {nr_servers} servers from {backend_name}",
        nr_servers=len(existing_servers),
        backend_name=backend_name,
    )


def _setup_server(
    backend_name: str,
    server: GPUServerWeighted,
    port: int,
    force_reload: bool = False,
):
    version = _get_version()

    response = get_session().post(
        url=settings.LB_DATA_PLANE_URL
        + f"configuration/backends/{backend_name}/servers",
        params={
            "version": version,
            "force_reload": force_reload,
        },
        auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
        json={
            "name": server.server_name,
            "address": str(server.public_ipaddr),
            "port": server.public_ports[port],
            "check": "enabled",
            "weight": server.weight,
        },
    )
    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as e:
        logger.error(e.response.text)
        raise

    logger.debug(
        "Setup server {server_name} on backend {backend_name}, "
        "with address {address} and port {port} and weight {weight}",
        server_name=server.server_name,
        backend_name=backend_name,
        address=server.public_ipaddr,
        port=server.public_ports[port],
        weight=server.weight,
    )


def _delete_server(
    backend_name: str,
    server_name: str,
    force_reload: bool = False,
):
    version = _get_version()

    response = get_session().delete(
        url=(
            settings.LB_DATA_PLANE_URL
            + f"configuration/backends/{backend_name}/servers/{server_name}"
        ),
        params={
            "version": version,
            "force_reload": force_reload,
        },
        auth=(settings.LB_USERNAME, settings.LB_PASSWORD),
    )
    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as e:
        logger.error(e.response.text)
        raise

    logger.debug(
        "Deleted server {server_name} from backend {backend_name}",
        server_name=server_name,
        backend_name=backend_name,
    )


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
    logger.info(
        "Setting up servers {server_names} on backend {backend_name} "
        "with port {internal_port}",
        server_names=", ".join(server.server_name for server in servers),
        backend_name=backend_name,
        internal_port=internal_port,
    )
    start_metrics = [
        GPUServerWeighted(
            **s.model_dump(),
            latency=0,
            utilization={i: 0.0 for i in range(s.nr_gpus)},
        )
        for s in servers
    ]
    _clear_backend(backend_name)
    time.sleep(1)

    for i, server in enumerate(start_metrics):
        force_reload = i == len(start_metrics) - 1
        _setup_server(backend_name, server, internal_port, force_reload=force_reload)

    return {f"{m.server_name}": m.weight for m in start_metrics}


def remove_servers(
    backend_name: str,
    servers: List[str],
):
    for i, server in enumerate(servers):
        force_reload = i == len(servers) - 1
        _delete_server(backend_name, server, force_reload)
