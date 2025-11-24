import datetime
import time
from ipaddress import IPv4Address
from typing import List, Dict, Any

from loguru import logger
from pydantic import ValidationError

from models import GPUServerOffer, GPUServer
from services.http_session import get_session
from services.vast.base import call_vast_endpoint
from settings import settings


def get_offers(
    filter_specs: Dict[str, Any],
    deny_list: List[int] = None,
) -> List[GPUServerOffer]:
    if deny_list is None:
        deny_list = []

    filters = {"q": filter_specs}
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
    result: List[GPUServerOffer] = []
    for offer in offers:
        if not offer["rentable"] or offer["id"] in deny_list:
            continue

        try:
            gpu_server_offer = GPUServerOffer(
                offer_id=offer["id"],
                gpu_name=offer["gpu_name"],
                nr_gpus=offer["num_gpus"],
                vram_per_gpu=offer["gpu_ram"],
                nr_cpus=offer["cpu_cores"],
                ram=offer["cpu_ram"],
                reliability=offer["reliability2"],
                price_per_hour=offer["search"]["totalHour"],
            )
        except ValidationError as e:
            logger.warning(
                "Received an invalid offer: {error}",
                error=str(e)
            )
            continue
        else:
            result.append(gpu_server_offer)
    return result


def create_instance(
    offer: GPUServerOffer,
    image: str,
    label: str,
) -> GPUServer:
    """
    Start a new instance on the given offer. Returns the GPUServer of the new instance.
    Throws an exception if the request fails.
    """
    command = {
        "cancel_unavail": False,
        "client_id": "me",
        "disk": 128,
        "env": {
            "INFLUXDB_URL": settings.INFLUXDB_URL,
            "INFLUXDB_TOKEN": settings.INFLUXDB_TOKEN,
            "INFLUXDB_ORG": settings.INFLUXDB_ORG,
            "INFLUXDB_BUCKET": settings.INFLUXDB_BUCKET,
            "VLLM_MODEL": settings.VLLM_MODEL,
            "VLLM_ARGS": settings.VLLM_ARGS,
            "HF_TOKEN": settings.HUGGINGFACE_TOKEN,
            "OLLAMA_MODEL": settings.OLLAMA_MODEL,
        },
        "extra": None,
        "force": False,
        "image": image,
        "image_login": f"-u vastai -p {settings.GITLAB_DEPLOY_TOKEN} registry.stopstaringatme.org",
        "jupyter_dir": None,
        "label": label,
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
        **offer.model_dump(),
    }

    return GPUServer.model_validate(server)


def is_in_error(instance: GPUServer) -> bool:
    try:
        update_status(instance)
    except ValueError:
        return True
    return instance.latest_status == "error" or (
        instance.latest_status_message
        and "error" in instance.latest_status_message.lower()
    )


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
        if is_in_error(instance):
            logger.error(
                "VAST server in error state with message '{msg}'",
                msg=instance.latest_status_message,
            )
            raise ValueError("Server failed to start")
        time.sleep(20)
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
    while True:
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
            response = get_session().get(
                url=instance.get_url_for_port(80) + "health",
                timeout=(10, 60),
            )
            response.raise_for_status()
        except Exception as e:
            logger.warning(
                "VAST server {instance_id} not happy connecting, with error {e}",
                instance_id=instance.instance_id,
                e=f"{type(e).__name__}: {e}",
            )
            time.sleep(20)
        else:
            break

    logger.info(
        "VAST server {instance_id} is now healthy",
        instance_id=instance.instance_id,
    )


def delete_instance(instance: GPUServer) -> bool:
    try:
        call_vast_endpoint(
            "DELETE",
            f"instances/{instance.instance_id}/",
            with_auth=True,
        )
    except Exception as e:
        logger.error(
            "Failed to delete failing server instance {instance_id}; {e}",
            instance_id=instance.instance_id,
            e=str(e),
        )
        return False
    else:
        return True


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
            if public_definition is None:
                logger.error(
                    "No public or private port available for instance {instance_id}",
                    instance_id=instance.instance_id,
                )
                instance.latest_status = "error"
                instance.latest_status_message = "ERROR: no private or public port available"
                continue
            private_port = int(private_definition.split("/")[0])
            public_port = int(public_definition[0]["HostPort"])
            instance.public_ports[private_port] = public_port

    return instance
