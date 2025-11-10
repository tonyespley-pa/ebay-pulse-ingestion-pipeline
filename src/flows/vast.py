import datetime
import time
from typing import Dict, List

from loguru import logger
from prefect import task
from prefect.artifacts import create_markdown_artifact
from prefect.futures import as_completed, PrefectFuture

from models import GPUServerOffer, GPUServer
from services.vast import (
    create_instance,
    get_offers,
    delete_instance,
    wait_for_startup,
    wait_for_healthy,
    is_in_error,
)
from services.vast.optimizer import select_optimal_offers
from settings import settings


@task(task_run_name="spin-up-{label}")
def spin_up_server(
        offer: GPUServerOffer,
        image: str,
        label: str,
        timeout: int = 15*60,
) -> GPUServer:
    """
    Spin up a VAST server from an offer and return the GPU Server.
    """
    instance = create_instance(offer, image, label)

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
        delete_instance(instance)
        create_markdown_artifact(
            f"""
# Failed to Start
Server {instance.instance_id} did not start within {timeout} seconds.

> {str(e)}
            """,
            key=f"server-{instance.instance_id}-failed-startup",
            description="VAST Server Failed Startup",
        )

        raise e

    logger.info(
        "Started VAST server {instance_id}, letting it settle for {settle} seconds",
        instance_id=instance.instance_id,
        settle=settings.GPU_SETTLE_TIME,
    )
    time.sleep(settings.GPU_SETTLE_TIME)

    try:
        if is_in_error(instance):
            raise TimeoutError("Server did not settle")
    except Exception as e:
        delete_instance(instance)
        logger.error(
            "Server {instance_id} did not settle after {timeout} seconds; {e}",
            instance_id=instance.instance_id,
            timeout=timeout_delta.total_seconds(),
            e=str(e),
        )
        create_markdown_artifact(
            f"""
# Failed to Settle
Server {instance.instance_id} did not settle within {timeout} seconds.

> {str(e)}
            """,
            key=f"server-{instance.instance_id}-failed-settle",
            description="VAST Server Failed Settle",
        )
        raise e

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


class ClusterBuilder:

    def __init__(
        self,
        filter_specs: Dict,
        nr_required_gpus: int,
        image: str,
        label: str,
    ):
        self.filter_specs = filter_specs
        self.nr_required_gpus = nr_required_gpus
        self.image = image
        self.label = label

        self.started_servers: List[GPUServer] = []
        self.failed_offers: List[int] = []
        self.servers_futures_map: Dict[PrefectFuture[GPUServer], GPUServerOffer] = {}

    def _select_best_offers(self, nr_gpus: int) -> List[GPUServerOffer]:
        if nr_gpus <= 0:
            logger.info("No outstanding offers to fill")
            return []

        offers = get_offers(self.filter_specs, self.failed_offers)
        logger.info(
            "Retrieved {nr_offers} offers to fill {nr_outstanding} GPUs",
            nr_offers=len(offers),
            nr_outstanding=nr_gpus,
        )
        selected_offers = select_optimal_offers(offers, nr_gpus)
        logger.info("Selected {nr_servers} servers", nr_servers=len(selected_offers))
        return selected_offers

    @property
    def nr_outstanding_gpus(self) -> int:
        return self.nr_required_gpus - self.nr_started_gpus - self.nr_expected_gpus

    @property
    def nr_started_gpus(self) -> int:
        return sum(s.nr_gpus for s in self.started_servers)

    @property
    def nr_expected_gpus(self) -> int:
        return sum(o.nr_gpus for o in self.servers_futures_map.values())

    def spin_up_servers(self, offers: List[GPUServerOffer]):
        for offer in offers:
            logger.debug("Spinning up server {offer_id}", offer_id=offer.offer_id)
            server_future = spin_up_server.submit(offer, self.image, self.label)
            self.servers_futures_map[server_future] = offer

    def wait_for_servers(self):
        """
        Wait for all server futures to complete. If one server future raises an Exception,
        add the offer for that server to the failed offers list, and return.

        Updates the list of offers and started servers accordingly.
        """

        for server_future in as_completed(list(self.servers_futures_map.keys())):
            try:
                server = server_future.result()
            except Exception as e:
                failing_offer = self.servers_futures_map[server_future]
                logger.warning(
                    "Failed to start offer {offer_id}; denying with error {e}",
                    offer_id=failing_offer.offer_id,
                )
                self.failed_offers.append(failing_offer.offer_id)
                del self.servers_futures_map[server_future]

                break

            self.started_servers.append(server)
            del self.servers_futures_map[server_future]

            logger.info(
                "Successfully started server {instance_id} from offer {offer_id}",
                offer_id=server.offer_id,
                instance_id=server.instance_id,
            )

    def _drain_expected_servers(self):
        if self.nr_expected_gpus <= 0:
            return

        retries = 5
        while retries > 0 and self.nr_expected_gpus > 0:
            retries -= 1
            self.wait_for_servers()
            _delete_servers(self.started_servers)

        if retries <= 0:
            logger.error("Failed to tear down all servers")

    def build(self) -> List[GPUServer]:
        retries = 150

        while retries > 0 and self.nr_started_gpus < self.nr_required_gpus:
            retries -= 1

            selected_offers = self._select_best_offers(self.nr_outstanding_gpus)
            self.spin_up_servers(selected_offers)
            self.wait_for_servers()

        if retries <= 0:
            logger.error(
                "Failed to start VAST cluster for {nr_required_gpus} GPUs; "
                "achieved to launch {nr_live_gpus} GPUs "
                "with {nr_expected_gpus} GPUs in progress.",
                nr_required_gpus=self.nr_required_gpus,
                nr_live_gpus=self.nr_started_gpus,
                nr_expected_gpus=self.nr_expected_gpus,
            )
            _delete_servers(self.started_servers)
            self.started_servers = []
            self._drain_expected_servers()

            raise TimeoutError("Failed to start VAST cluster")

        return self.started_servers


@task(task_run_name="cluster-{label}", timeout_seconds=None)
def start_processing_cluster(
        filter_specs: Dict,
        nr_required_gpus: int,
        image: str,
        label: str,
) -> List[GPUServer]:
    """
    Starting Vast.ai servers, filling a total with nr_required_gpu's.
    If an offer is not able to start, deny it and find another solution.
    Returns the list of `GPUServer` objects that have been started
    """
    logger.info("Starting VAST cluster")
    builder = ClusterBuilder(filter_specs, nr_required_gpus, image, label)
    started_servers = builder.build()
    logger.info(
        "Started the {nr_servers} server, {nr_gpus} GPU VAST cluster",
        nr_servers=len(started_servers),
        nr_gpus=builder.nr_started_gpus,
    )
    return started_servers


def _delete_servers(servers: List[GPUServer]):
    retries = 5
    deleted: List[GPUServer] = []
    pause_seconds = 0
    while retries > 0 and len(servers) > 0:
        retries -= 1

        time.sleep(pause_seconds)
        pause_seconds = 0
        for server in servers:
            if delete_instance(server):
                deleted.append(server)
            else:
                pause_seconds += 1
        servers = [s for s in servers if s not in deleted]


@task
def tear_down_processing_cluster(servers: List[GPUServer]):
    logger.info("Tearing down {nr_servers} server VAST cluster", nr_servers=len(servers))
    _delete_servers(servers)
