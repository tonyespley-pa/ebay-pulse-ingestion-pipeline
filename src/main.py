import datetime
import hashlib
import json
import sys
from pathlib import Path
from typing import List, Dict

import pytimeparse
from loguru import logger
from prefect import flow
from prefect.futures import as_completed, PrefectFuture
from prefect.task_runners import ConcurrentTaskRunner

from flows.brandwatch import clear_queries
from flows.ha_proxy import (
    configure_tagging_backend,
    configure_embedding_backend,
    remove_embedding_backend,
    remove_tagging_backend,
)
from flows.ingest import process_query
from flows.vast import start_processing_cluster, teardown_processing_cluster
from models import QueryDefinition
from settings import settings


def create_query_definitions(query_configs: List[Dict]) -> List[QueryDefinition]:
    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))

    return [
        QueryDefinition(
            marketplace=query_config.get("name"),
            query=query_config.get("booleanQuery"),
            # TODO using defaults now, may want to specify in config
        )
        for query_config in query_configs
    ]


@flow(task_runner=ConcurrentTaskRunner())
def pipeline(
    config_filepath: Path,
    out_path: Path,
    start_date: datetime.datetime,
    end_date: datetime.datetime,
) -> None:
    logger.info(
        "Starting pipeline reading from {config_filepath} "
        "between {start_date} and {end_date}",
        config_filepath=config_filepath,
        start_date=start_date,
        end_date=end_date,
    )

    with open("vast-filters.json") as f:
        vast_filters = json.load(f)

    tagging_cluster = start_processing_cluster.submit(
        vast_filters["tagging"],
        settings.NR_TAGGING_GPUS,
        settings.TAGGER_IMAGE,
        "Tagging",
    )
    tagging_cluster_weights = configure_tagging_backend.submit(tagging_cluster)

    embedding_cluster = start_processing_cluster.submit(
        vast_filters["embedding"],
        settings.NR_EMBEDDING_GPUS,
        settings.EMBEDDER_IMAGE,
        "Embedding",
    )
    embedding_cluster_weights = configure_embedding_backend.submit(embedding_cluster)

    with open(config_filepath) as f:
        file_content = f.read()

    config_file_hash = hashlib.md5(file_content.encode("utf-8")).hexdigest()
    query_config = json.loads(file_content)
    query_definitions = create_query_definitions(query_configs=query_config)

    clear_queries.fn()

    process_futures: List[PrefectFuture[List[PrefectFuture]]] = []
    for query_definition in query_definitions:
        process_future = process_query.submit(
            out_path=out_path,
            config_file_hash=config_file_hash,
            query_definition=query_definition,
            start_date=start_date,
            end_date=end_date,
            tagging_cluster_weights=tagging_cluster_weights,
            embedding_cluster_weights=embedding_cluster_weights,
        )
        process_futures.append(process_future)

    for process_future in as_completed(process_futures):
        try:
            process_result = process_future.result()
            for ingest_future in as_completed(process_result):
                try:
                    ingest_future.result()
                except Exception:
                    logger.exception("Failed ingestion task")
        except Exception:
            logger.exception("Failed processing task")

    remove_embedding_backend.fn(embedding_cluster)
    teardown_processing_cluster.fn(embedding_cluster)
    remove_tagging_backend.fn(tagging_cluster)
    teardown_processing_cluster.fn(tagging_cluster)


def main(since: str):
    since_seconds = pytimeparse.parse(since)
    end_date = datetime.date.today()
    start_date = end_date - datetime.timedelta(seconds=since_seconds)
    output_files = pipeline(
        Path("query_list_small.json"),
        Path("output"),
        start_date,
        end_date,
    )
    print(output_files)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2d")
