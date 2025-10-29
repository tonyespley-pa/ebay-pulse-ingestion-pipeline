import asyncio
import datetime
from typing import Dict, List

from loguru import logger
from prefect import task
from prefect.client.orchestration import get_client
from prefect.futures import as_completed, PrefectFuture
from prefect.utilities.asyncutils import run_coro_as_sync, run_sync_in_worker_thread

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
def spin_up_server(offer: GPUServerOffer, timeout: int = 15*60) -> GPUServer:
    """
    Spin up a VAST server rom an offer and return the GPU Server.
    """
    instance = create_instance(offer)

    timeout_delta = datetime.timedelta(seconds=timeout)
    try:
        wait_for_startup(instance, timeout_delta)
        wait_for_healthy(instance, timeout_delta)
    except (TimeoutError, ValueError) as e:
        delete_instance(instance)
        raise e

    logger.info(
        "Started VAST server {instance_id}, letting it settle for {settle} seconds",
        instance_id=instance.instance_id,
        settle=settings.GPU_SETTLE_TIME,
    )
    run_sync_in_worker_thread(asyncio.sleep, settings.GPU_SETTLE_TIME)

    return instance


def ensure_tag_limits(servers: List[GPUServer]) -> None:
    """
    Ensure tag-based concurrency limits exist and match capacity.
    For each server, we enforce: tag = f"to:{server.server_name}", limit = server.nr_gpus
    """

    async def _ensure():
        async with get_client() as c:
            for server in servers:
                tag = f"tagger:{server.server_name}"
                cap = int(server.nr_gpus)

                try:
                    cur = await c.read_concurrency_limit_by_tag(tag)
                    if cur and cur.concurrency_limit == cap:
                        continue
                    await c.delete_concurrency_limit_by_tag(tag)
                    await c.create_concurrency_limit(tag=tag, concurrency_limit=cap)
                except Exception:
                    try:
                        await c.create_concurrency_limit(tag=tag, concurrency_limit=cap)
                    except Exception:
                        raise

    run_coro_as_sync(_ensure())


@task
def start_processing_cluster(nr_required_gpus: int) -> List[GPUServer]:
    """
    Starting Vast.ai servers, filling a total of nr_required_gpu's.
    If an offer is not able to start, deny it and find another solution.
    Returns the list of `GPUServer` objects that have been started
    """
    logger.info("Starting VAST cluster")
    started_servers: List[GPUServer] = []
    failed_offers: List[GPUServerOffer] = []

    current_gpus = 0
    while current_gpus < nr_required_gpus:
        offers = get_offers(failed_offers)
        logger.info("Retrieved {nr_offers} offers", nr_offers=len(offers))

        selected_offers = select_optimal_offers(offers, nr_required_gpus - current_gpus)
        logger.info("Selected {nr_servers} servers", nr_servers=len(selected_offers))

        servers_futures_map: Dict[PrefectFuture[GPUServer], GPUServerOffer] = {}
        servers_futures: List[PrefectFuture[GPUServer]] = []
        for server in selected_offers:
            future = spin_up_server.submit(server)
            servers_futures_map[future] = server
            servers_futures.append(future)

        for server_future in as_completed(servers_futures):
            try:
                server = server_future.result()
                started_servers.append(server)
                current_gpus += server.nr_gpus
            except Exception as e:
                failing_offer = servers_futures_map[server_future]
                logger.warning(
                    "Failed to start offer {offer_id}; denying",
                    offer_id=failing_offer.offer_id,
                )
                failed_offers.append(failing_offer)

    ensure_tag_limits(started_servers)

    logger.info("Started the {nr_servers} server VAST cluster")
    return started_servers


@task
def tear_down_processing_cluster(servers: List[GPUServer]):
    logger.info(
        "Tearing down {nr_servers} server VAST cluster",
        nr_servers=len(servers),
    )
    for server in servers:
        delete_instance(server)
