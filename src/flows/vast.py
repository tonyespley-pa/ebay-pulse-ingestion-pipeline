import asyncio
import datetime
import time
from typing import Dict, List

from loguru import logger
from prefect import task
from prefect.artifacts import create_markdown_artifact
from prefect.futures import as_completed, PrefectFuture
from prefect.utilities.asyncutils import run_sync_in_worker_thread

from models import GPUServerOffer, GPUServer
from services.vast import (
    create_instance,
    get_offers,
    delete_instance,
    wait_for_startup, wait_for_healthy,
)
from services.vast.optimizer import select_optimal_offers
from settings import settings


@task
def spin_up_server(
        offer: GPUServerOffer,
        image: str,
        timeout: int = 15*60,
) -> GPUServer:
    """
    Spin up a VAST server from an offer and return the GPU Server.
    """
    instance = create_instance(offer, image)

    create_markdown_artifact(
        f"""
# Server Started
Just started server {instance.instance_id}

*GPU*: {instance.nr_gpus} x {instance.gpu_name}
*VRAM*: {instance.vram_per_gpu} bytes per GPU
*CPU*: {instance.nr_cpus}
*RAM*: {instance.ram} bytes in total
*Reliability*: {instance.reliability}

Now waiting for it to settle...
        """,
        key=f"server-{instance.instance_id}-started",
        description="VAST Server Started",
    )

    timeout_delta = datetime.timedelta(seconds=timeout)
    try:
        wait_for_startup(instance, timeout_delta)
        wait_for_healthy(instance, timeout_delta)
    except Exception as e:
        try:
            delete_instance(instance)
        except Exception:
            logger.error(
                "Failed to delete failing server instance {instance_id}; {e}",
                instance_id=instance.instance_id,
                e=str(e),
            )

        create_markdown_artifact(
            f"""
# Failed to Start
Server {instance.instance_id} did not start within {timeout} seconds.

> {str(e)}
            """,
            key=f"server-{instance.instance_id}-failed",
            description="VAST Server Failed",
        )

        raise e

    logger.info(
        "Started VAST server {instance_id}, letting it settle for {settle} seconds",
        instance_id=instance.instance_id,
        settle=settings.GPU_SETTLE_TIME,
    )
    time.sleep(settings.GPU_SETTLE_TIME)

    create_markdown_artifact(
        f"""
# Server Settled and Ready to go
Settled server {instance.instance_id}

*IP Address*: {instance.public_ipaddr}
        """,
        key=f"server-{instance.instance_id}-settled",
        description="VAST Server Settled and Ready to Go",
    )

    return instance


@task
def start_processing_cluster(
        filter_specs: Dict,
        nr_required_gpus: int,
        image: str,
) -> List[GPUServer]:
    """
    Starting Vast.ai servers, filling a total with nr_required_gpu's.
    If an offer is not able to start, deny it and find another solution.
    Returns the list of `GPUServer` objects that have been started
    """
    logger.info("Starting VAST cluster")
    started_servers: List[GPUServer] = []
    failed_offers: List[int] = []

    servers_futures_map: Dict[PrefectFuture[GPUServer], GPUServerOffer] = {}
    servers_futures: List[PrefectFuture[GPUServer]] = []
    nr_expected_gpus = 0
    nr_live_gpus = 0
    while nr_required_gpus - nr_live_gpus > 0:
        nr_outstanding_gpus = nr_required_gpus - nr_live_gpus - nr_expected_gpus
        if nr_outstanding_gpus > 0:
            offers = get_offers(filter_specs, failed_offers)
            logger.info(
                "Retrieved {nr_offers} offers to fill {nr_outstanding} GPUs",
                nr_offers=len(offers),
                nr_outstanding=nr_outstanding_gpus,
            )
            selected_offers = select_optimal_offers(offers, nr_outstanding_gpus)
            logger.info("Selected {nr_servers} servers", nr_servers=len(selected_offers))
        else:
            logger.info("No outstanding offers to fill")
            selected_offers = []

        for server in selected_offers:
            logger.debug(
                "Spinning up server {offer_id}",
                offer_id=server.offer_id,
            )
            server_future = spin_up_server.submit(server, image)
            nr_expected_gpus += server.nr_gpus
            servers_futures_map[server_future] = server
            servers_futures.append(server_future)

        for server_future in as_completed(servers_futures):
            try:
                server = server_future.result()
                started_servers.append(server)
                nr_live_gpus += server.nr_gpus
                nr_expected_gpus -= server.nr_gpus
                logger.info(
                    "Successfully started server {instance_id} from offer {offer_id}",
                    offer_id=server.offer_id,
                    instance_id=server.instance_id,
                )
            except Exception as e:
                failing_offer = servers_futures_map[server_future]
                logger.warning(
                    "Failed to start offer {offer_id}; denying",
                    offer_id=failing_offer.offer_id,
                )
                failed_offers.append(failing_offer.offer_id)
                nr_expected_gpus -= failing_offer.nr_gpus
                break

    logger.info(
        "Started the {nr_servers} server, {nr_gpus} VAST cluster",
        nr_servers=len(started_servers),
        nr_gpus=nr_live_gpus,
    )
    return started_servers


@task
def tear_down_processing_cluster(servers: List[GPUServer]):
    logger.info(
        "Tearing down {nr_servers} server VAST cluster",
        nr_servers=len(servers),
    )
    for server in servers:
        delete_instance(server)
