import datetime
import time
from typing import Dict, Any, List

from loguru import logger
from prefect import task

from models import GPUServerOffer, GPUServer
from services.vast import create_instance, update_status, get_offers
from services.vast.optimizer import select_optimal_offers


@task
def select_offers(nr_gpus_required: int) -> List[GPUServerOffer]:
    """
    Search for appropriate offers and select the best ones to reach the nr_gpus_required.
    """

    offers = get_offers()

    try:
        optimal_offers = select_optimal_offers(offers, nr_gpus_required)
    except ValueError as e:
        logger.exception(e)
        raise e

    return optimal_offers

@task
def spin_up_server(offer: GPUServerOffer, timeout: int = 15*60) -> GPUServer:
    """
    Spin up a VAST server and return the hostname.
    """
    instance = create_instance(offer)

    start_time = datetime.datetime.now()
    update_status(instance)
    while not instance.latest_status == "running":
        if datetime.datetime.now() - start_time > datetime.timedelta(seconds=timeout):
            logger.error(
                "VAST server did not start within {timeout} seconds; "
                "status {status}; message {msg}",
                timeout=timeout,
                status=instance.latest_status,
                msg=instance.latest_status_message,
            )
            raise TimeoutError("Server failed to start")
        if instance.latest_status == "error":
            logger.error(
                "VAST server in error state with message '{msg}'",
                msg=instance.latest_status_message,
            )
            raise ValueError("Server failed to start")
        time.sleep(12)
        update_status(instance)


@task

