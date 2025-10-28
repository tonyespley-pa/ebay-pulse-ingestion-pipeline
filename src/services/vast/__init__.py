import datetime
import http
from ipaddress import IPv4Address
from typing import Dict, List, Any

import backoff
import requests
from loguru import logger

from models import GPUServerOffer, GPUServer
from settings import settings


def get_offers(deny_list: List[GPUServerOffer] = None) -> List[GPUServerOffer]:
    filters = {
        "q": {
            "rentable": {
              "eq": True
            },
            "gpu_name": {
              "in": ["RTX 4090", "RTX 5090"],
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
        if offer["rentable"] and offer not in deny_list
    ]


def create_instance(offer: GPUServerOffer) -> GPUServer:
    """
    Start a new instance on the given offer. Returns the GPUServer of the new instance.
    Throws an exception if the request fails.
    """
    command = {
        "cancel_unavail": False,
        "client_id": "me",
        "disk": 128,
        "env": {
            "VLLM_MODEL": settings.VLLM_MODEL,
            "VLLM_ARGS": settings.VLLM_ARGS,
            "HF_TOKEN": settings.HUGGINGFACE_TOKEN,
        },
        "extra": None,
        "force": False,
        "image": settings.TAGGER_IMAGE,
        "image_login": f"-u vastai -p {settings.GITLAB_DEPLOY_TOKEN} registry.stopstaringatme.org",
        "jupyter_dir": None,
        "label": "Pulse",
        "lang_utf8": False,
        "onstart": None,
        "price": None,
        "python_utf8": False,
        "runtype": "ssh",
        "template_hash_id": None,
        "use_jupyter_lab": False,
        "user": None,
    }
    logger.debug(
        "Starting new instance on offer {offer_id}, with command {command}",
        offer_id=offer.offer_id,
        command=command,
    )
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


def delete_instance(instance: GPUServer):
    response = requests.delete(
        url=f"https://console.vast.ai/api/v0/instances/{instance.instance_id}/",
        headers={
            "Authorization": f"Bearer {settings.VASTAI_API_TOKEN}",
        }
    )
    response.raise_for_status()


def update_status(instance: GPUServer) -> GPUServer:
    """
    Updates the local status of an instance from remote. This happens in-place.
    """

    @backoff.on_exception(
        backoff.expo,
        requests.exceptions.RequestException,
        max_time=30*60,
        giveup=lambda e: e.response.status_code != http.HTTPStatus.TOO_MANY_REQUESTS,
    )
    def retrieve_status():
        response = requests.get(
            url=f"https://console.vast.ai/api/v0/instances/{instance.instance_id}/",
            headers={
                "Authorization": f"Bearer {settings.VASTAI_API_TOKEN}",
            }
        )
        response.raise_for_status()
        return response.json()["instances"]

    status = retrieve_status()
    if not status:
        logger.warning(
            "No active server with instance id {instance_id}",
            instance_id=instance.instance_id,
        )
        raise KeyError("No instance active for that GPU Server")

    logger.debug("Status of new instance is: {status}", status=status)
    instance.latest_status = status["actual_status"]
    instance.latest_status_message = status["status_msg"]
    instance.public_ipaddr = IPv4Address(status["public_ipaddr"])
    instance.public_ports = {}
    if "ports" in status:
        for private_definition, public_definition in status["ports"].items():
            private_port = int(private_definition.split("/")[0])
            public_port = int(public_definition[0]["HostPort"])
            instance.public_ports[private_port] = public_port

    return instance
