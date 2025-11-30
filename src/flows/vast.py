import datetime
import json
import time
from pathlib import Path
from typing import Dict, List

from loguru import logger
from prefect import task
from prefect.futures import as_completed, PrefectFuture

from flows.ha_proxy import configure_tagging_backend, configure_embedding_backend
from models import GPUServerOffer, GPUServer, GPUCluster
from services.vast import create_instance, update_status, get_offers, delete_instance
from services.vast.optimizer import select_optimal_offers
from settings import settings


@task
def spin_up_server(
    offer: GPUServerOffer,
    image: str,
    label: str,
    timeout: int = settings.VASTAI_SERVER_START_TIMEOUT,
) -> GPUServer:
    """
    Spin up a VAST server and return the hostname.
    """
    label = f"{settings.VASTAI_LABEL_BASE}-{label}"
    instance = create_instance(offer, image, label)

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
            delete_instance(instance)
            raise TimeoutError("Server failed to start")
        if instance.latest_status == "error":
            logger.error(
                "VAST server in error state with message '{msg}'",
                msg=instance.latest_status_message,
            )
            delete_instance(instance)
            raise ValueError("Server failed to start")
        time.sleep(12)
        update_status(instance)

    return instance


@task(task_run_name="Creating Cluster {cluster_name}")
def start_processing_cluster(
    cluster_name: str,
    filter_spec: Dict,
    nr_required_gpus: int,
    image: str,
    label: str,
) -> List[GPUServer]:
    """
    Starting Vast.ai servers, filling a total of nr_required_gpu's.
    If an offer is not able to start, deny it and find another solution.
    Returns the list of `GPUServer` objects that have been started
    """
    logger.info("Starting VAST cluster '{cluster_name}'", cluster_name=cluster_name)
    started_servers: List[GPUServer] = []
    failed_offers: List[int] = []

    current_gpus = 0
    while current_gpus < nr_required_gpus:
        offers = get_offers(filter_spec, failed_offers)
        logger.info("Retrieved {nr_offers} offers", nr_offers=len(offers))

        selected_offers = select_optimal_offers(offers, nr_required_gpus - current_gpus)
        logger.info("Selected {nr_servers} servers", nr_servers=len(selected_offers))

        servers_futures_map: Dict[PrefectFuture[GPUServer], GPUServerOffer] = {}
        servers_futures: List[PrefectFuture[GPUServer]] = []
        for server in selected_offers:
            future = spin_up_server.submit(server, image, label)
            servers_futures_map[future] = server
            servers_futures.append(future)

        for server_future in as_completed(servers_futures):
            try:
                server = server_future.result()
                if server.latest_status == "error":
                    raise ValueError("VAST server failed to start")
            except Exception as e:
                failing_offer = servers_futures_map[server_future]
                logger.warning(
                    "Failed to start offer {offer_id}; denying with error {e}",
                    offer_id=failing_offer.offer_id,
                    e=str(e),
                )
                failed_offers.append(failing_offer.offer_id)
            else:
                started_servers.append(server)
                current_gpus += server.nr_gpus

    logger.info(
        "Started the {nr_servers} server VAST cluster labeled {label}",
        nr_servers=len(started_servers),
        label=label,
    )
    return started_servers


@task
def teardown_processing_cluster(servers: List[GPUServer]) -> None:
    for server in servers:
        delete_instance(server)


@task
def start_vast_clusters(vast_filters_path: Path) -> GPUCluster:
    """
    Start a farm of Vast.ai servers, as defined in the settings.
    Returns a GPUCluster, containing both the tagging and embeddings information.
    """
    with open(vast_filters_path) as f:
        vast_filters = json.load(f)

    tagging_cluster_future = start_processing_cluster.submit(
        "tagging",
        vast_filters["tagging"],
        settings.NR_TAGGING_GPUS,
        settings.TAGGER_IMAGE,
        "Tagging",
    )
    tagging_cluster_weights_future = configure_tagging_backend.submit(tagging_cluster_future)

    embedding_cluster_future = start_processing_cluster.submit(
        "embedding",
        vast_filters["embedding"],
        settings.NR_EMBEDDING_GPUS,
        settings.EMBEDDER_IMAGE,
        "Embedding",
    )
    embedding_cluster_weights_future = configure_embedding_backend.submit(embedding_cluster_future)

    try:
        tagging_servers = tagging_cluster_future.result()
    except Exception as e:
        logger.error(
            "Failed to start tagging cluster, error {error}",
            error=f"{type(e).__name__}: {e}",
        )
        raise e

    try:
        embedding_servers = embedding_cluster_weights_future.result()
    except Exception as e:
        logger.error(
            "Failed to start embedding cluster, error {error}",
            error=f"{type(e).__name__}: {e}",
        )
        raise e

    try:
        tagging_weights = tagging_cluster_weights_future.result()
    except Exception as e:
        logger.error(
            "Failed to configure tagging cluster, error {error}",
            error=f"{type(e).__name__}: {e}",
        )
        raise e

    try:
        embedding_weights = embedding_cluster_weights_future.result()
    except Exception as e:
        logger.error(
            "Failed to configure embedding cluster, error {error}",
            error=f"{type(e).__name__}: {e}",
        )
        raise e

    return GPUCluster(
        embedding_servers=embedding_servers,
        embedding_weights=embedding_weights,
        tagging_servers=tagging_servers,
        tagging_weights=tagging_weights,
    )
