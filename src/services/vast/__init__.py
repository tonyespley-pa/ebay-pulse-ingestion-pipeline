import datetime
from ipaddress import IPv4Address
from typing import Dict, List, Any

import requests
from loguru import logger

from models import GPUServerOffer, GPUServer
from settings import settings


def get_offers() -> List[GPUServerOffer]:
    filters = {
        "q": {
            "rentable": {
              "eq": True
            },
            "gpu_name": {
              "in": ["RTX 4090", "RTX 5090"],
            },
            "num_gpus": {
              "gte": 4
            },
        }
    }
    response = requests.put(
        url="https://console.vast.ai/api/v0/search/asks",
        json=filters,
    )
    response.raise_for_status()
    offers = response.json()["offers"]
    return [
        GPUServerOffer(
            offer_id=offer["id"],
            gpu_name=offer["gpu_name"],
            nr_gpus=offer["num_gpus"],
            vram_per_gpu=offer["gpu_ram"],
            nr_cpus=offer["cpu_cores"],
            ram=offer["cpu_ram"],
            reliability=offer["reliability2"],
            price_per_hour=offer["search"]["totalHour"],
        )
        for offer in offers
        if offer["rentable"]
    ]


def create_instance(offer: GPUServerOffer) -> GPUServer:
    """
    Start a new instance on the given offer. Returns the GPUServer of the new instance.
    Throws an exception if the request fails.
    """
    command = {
        "image": "registry.stopstaringatme.org/insights-genie/vllm-template:2-dynamic-nr-of-gpus",
        "disk": 128,
        "extra_env": {
            "VLLM_MODEL": settings.VLLM_MODEL,
            "VLLM_ARGS": settings.VLLM_ARGS,
            "HF_TOKEN": settings.HF_TOKEN,
        },
        "runtype": "ssh",
        # "onstart": "pip install -r requirements.txt",
        # "label": "training-job-1",
        "image_login": f"-u vastai -p {settings.GITLAB_DEPLOY_TOKEN} registry.stopstaringatme.org",
        # "price": 0.4,
        "target_state": "running",
        "cancel_unavail": True,
        # "vm": false,
        "client_id": "me",
        "apikey_id": f"{settings.VASTAI_API_TOKEN}",
    }
    response = requests.put(
        url=f"https://console.vast.ai/api/v0/asks/{offer.offer_id}/",
        json=command,
        headers={
            "Authorization": f"Bearer {settings.VASTAI_API_TOKEN}",
        }
    )
    response.raise_for_status()

    contract = response.json()
    if not contract.get("success", False):
        raise ValueError(contract)

    server = {
        "instance_id": contract["new_contract"],
        "active_since": datetime.datetime.now(),
        "latest_status": "new",
        **offer.model_dump()
    }

    return GPUServer.model_validate(server)


def update_status(instance: GPUServer) -> GPUServer:
    """
    Returns the status fields of a given instance.
    """
    response = requests.get(
        url=f"https://console.vast.ai/api/v0/instances/{instance.instance_id}/",
        headers={
            "Authorization": f"Bearer {settings.VASTAI_API_TOKEN}",
        }
    )
    response.raise_for_status()
    status = response.json()["instances"]

    if not status:
        logger.info(
            "No active server with instance id {instance_id}",
            instance_id=instance.instance_id,
        )
        raise KeyError("No instance active for that GPU Server")

    logger.debug(
        "Status of new instance is: {status}",
        status=status,
    )
    instance.latest_status = status["actual_status"]
    instance.latest_status_message = status["status_msg"]
    instance.public_ipaddr = IPv4Address(status["public_ipaddr"])
    instance.public_ports = {}
    if "ports" in status:
        for private_definition, public_definition in status["ports"].items():
            private_port = int(private_definition.split("/")[0])
            public_port = int(public_definition[0]["HostPort"])
            instance.public_ports[private_port] = public_port
    else:
        logger.warning(
            "No ports available for instance id {instance_id}",
            instance_id=instance.instance_id,
        )
    logger.debug("Instance status: {status}", status=instance.latest_status)
