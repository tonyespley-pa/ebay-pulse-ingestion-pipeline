import datetime
import hashlib
import json
import sys
from pathlib import Path
import time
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
from flows.ingest import extract_query, ingest_tagged_posts
from flows.tag import tag_posts
from flows.vast import start_processing_cluster, teardown_processing_cluster
from models import QueryDefinition, IngestionSummary
from settings import settings


def create_query_definitions(
        query_configs: List[Dict],
        start_date: datetime.datetime,
) -> List[QueryDefinition]:
    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))

    return [
        QueryDefinition(
            marketplace=query_config.get("name"),
            query=query_config.get("booleanQuery"),
            start_date=start_date,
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
) -> List[IngestionSummary]:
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
    query_definitions = create_query_definitions(
        query_configs=query_config,
        start_date=start_date,
    )

    # Extract batches from the Brandwatch queries
    clear_queries.fn()

    query_iter = iter(query_definitions)
    extracted_batches_futures: List[PrefectFuture[List[Path]]] = []
    
    # Submit initial batch
    while len(extracted_batches_futures) < min(settings.BRANDWATCH_MAX_NR_QUERIES, len(query_definitions)):
        query_definition = next(query_iter)
        extracted_batches_future = extract_query.submit(
            out_path=out_path,
            config_file_hash=config_file_hash,
            query_definition=query_definition,
            start_date=start_date,
            end_date=end_date,
        )
        extracted_batches_futures.append(extracted_batches_future)

    # Tag and ingest
    ingested_batch_futures: List[PrefectFuture[IngestionSummary]] = []
    tagged_batch_futures: List[PrefectFuture[Path]] = []
    while extracted_batches_futures:
        for extracted_batches_future in as_completed(extracted_batches_futures):
            # get the extracted batches
            try:
                extracted_batches = extracted_batches_future.result()
                extracted_batches_futures.remove(extracted_batches_future)
            except Exception:
                logger.error("Failed to extract batches; ignoring")
                continue

            logger.debug(
                "Starting tagging for files: {extracted_batches_files}",
                extracted_batches_files=", ".join(str(file) for file in extracted_batches),
            )

            # Submit tagging jobs
            for extracted_batch in extracted_batches:
                tagged_batch_future = tag_posts.submit(
                    out_path=out_path,
                    config_file_hash=config_file_hash,
                    posts_file=extracted_batch,
                    tagging_cluster_weights=tagging_cluster_weights,
                    embedding_cluster_weights=embedding_cluster_weights,
                )
                tagged_batch_futures.append(tagged_batch_future)
            
            # Submit next query to maintain the window
            try:
                query_definition = next(query_iter)
                new_future = extract_query.submit(
                    out_path=out_path,
                    config_file_hash=config_file_hash,
                    query_definition=query_definition,
                    start_date=start_date,
                    end_date=end_date,
                )
                extracted_batches_futures.append(new_future)
            except StopIteration:
                pass  # No more queries to submit
        time.sleep(2)


    for tagged_batch_future in as_completed(tagged_batch_futures):
        try:
            tagged_batch = tagged_batch_future.result()
        except Exception:
            logger.error("Failed to tag batch; ignoring")
            continue

        logger.debug(
            "Starting ingesting file {tagged_batch_file}",
            tagged_batch_file=tagged_batch,
        )
        ingested_batch_future = ingest_tagged_posts.submit(tagged_batch)
        ingested_batch_futures.append(ingested_batch_future)

    ingested_batches: List[IngestionSummary] = []
    for ingested_batch_future in as_completed(ingested_batch_futures):
        try:
            ingested_batch = ingested_batch_future.result()
        except Exception:
            logger.error("Failed to ingest batch; ignoring")
            continue

        ingested_batches.append(ingested_batch)

    embedding_servers = embedding_cluster.result()
    tagging_servers = tagging_cluster.result()
    
    remove_embedding_backend.submit(embedding_servers).result()
    teardown_processing_cluster.submit(embedding_servers).result()
    remove_tagging_backend.submit(tagging_servers).result()
    teardown_processing_cluster.submit(tagging_servers).result()

    return ingested_batches


def main(since: str):
    since_seconds = pytimeparse.parse(since)
    end_date = datetime.date.today()
    start_date = end_date - datetime.timedelta(seconds=since_seconds)
    output_files = pipeline(
        Path("query_list_all.json"),
        Path("output"),
        start_date,
        end_date,
    )
    print(output_files)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2d")
