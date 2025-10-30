import datetime
import time
from ipaddress import IPv4Address
from typing import List

import requests
from loguru import logger

from models import GPUServerOffer, GPUServer
from services.vast.base import call_vast_endpoint
from settings import settings


def get_offers(deny_list: List[GPUServerOffer] = None) -> List[GPUServerOffer]:
    filters = {
        "q": {
            "rentable": {
              "eq": True
            },
            "verified": {
              "eq": True
            },
            "gpu_name": {
              "in": ["RTX 4090", "RTX 5090"],
            },
        }
    }
    result = call_vast_endpoint(
        "PUT",
        "search/asks",
        data=filters,
    )
    offers = result["offers"]
    logger.debug(
        "Offers for GPUs: {gpu_names}",
        gpu_names=", ".join(o["gpu_name"] for o in offers),
    )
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
            "OLLAMA_MODEL": settings.OLLAMA_MODEL,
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

    contract = call_vast_endpoint(
        "PUT",
        f"asks/{offer.offer_id}/",
        command,
        with_auth=True,
    )
    if not contract.get("success", False):
        raise ValueError(contract)

    server = {
        "instance_id": contract["new_contract"],
        "active_since": datetime.datetime.now(),
        "latest_status": "new",
        **offer.model_dump()
    }

    return GPUServer.model_validate(server)


def wait_for_startup(instance: GPUServer, timeout_delta: datetime.timedelta):
    logger.info(
        "Waiting for startup for instance {instance_id}. ",
        instance_id=instance.instance_id,
    )
    start_time = datetime.datetime.now()
    update_status(instance)
    while not instance.latest_status == "running":
        if datetime.datetime.now() - start_time > timeout_delta:
            logger.error(
                "VAST server did not start within {timeout} seconds; "
                "status {status}; message {msg}",
                timeout=timeout_delta.total_seconds(),
                status=instance.latest_status,
                msg=instance.latest_status_message,
            )
            raise TimeoutError("Server failed to start")
        if (
                instance.latest_status == "error"
                or (
                instance.latest_status_message
                and "error" in instance.latest_status_message.lower()
        )
        ):
            logger.error(
                "VAST server in error state with message '{msg}'",
                msg=instance.latest_status_message,
            )
            raise ValueError("Server failed to start")
        time.sleep(20)
        update_status(instance)
    logger.info(
        "Instance {instance_id} is now running. ",
        instance_id=instance.instance_id,
    )


def wait_for_healthy(instance: GPUServer, timeout_delta: datetime.timedelta):
    logger.info(
        "Waiting for healthy for instance {instance_id}. ",
        instance_id=instance.instance_id,
    )
    start_time = datetime.datetime.now()
    healthy = False
    while not healthy:
        if datetime.datetime.now() - start_time > timeout_delta:
            logger.error(
                "VAST server did not become healthy within {timeout} seconds; "
                "status {status}; message {msg}",
                timeout=timeout_delta.total_seconds(),
                status=instance.latest_status,
                msg=instance.latest_status_message,
            )
            raise TimeoutError("Server failed to start")

        try:
            response = requests.get(instance.get_url_for_port(80) + "health")
            response.raise_for_status()
        except Exception as e:
            logger.warning(
                "VAST server {instance_id} not accepting connection with error {e}",
                instance_id=instance.instance_id,
                e=str(e),
            )
        else:
            health_status = response.json()
            healthy = health_status["status"] == "healthy"

        time.sleep(20)
    logger.info(
        "VAST server {instance_id} is now healthy",
        instance_id=instance.instance_id,
    )


def delete_instance(instance: GPUServer):
    call_vast_endpoint(
        "DELETE",
        f"instances/{instance.instance_id}/",
        with_auth=True,
    )


def update_status(instance: GPUServer) -> GPUServer:
    result = call_vast_endpoint(
        "GET",
        f"instances/{instance.instance_id}/",
        with_auth=True,
    )
    status = result.get("instances", None)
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
