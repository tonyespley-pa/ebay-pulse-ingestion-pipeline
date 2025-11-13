import datetime
import hashlib
import json
import sys
from pathlib import Path
from typing import List, Tuple, Dict

import pytimeparse
from loguru import logger
from prefect import flow
from prefect.futures import as_completed, PrefectFuture
from prefect.task_runners import ConcurrentTaskRunner

from flows.brandwatch import clear_queries

from models import QueryDefinition
from services.brandwatch import BrandwatchRetriever
from services.file_storage import write_post_batch
from flows.ingest import process_query
from flows.tag import tag_posts
from flows.clickhouse import persist_to_clickhouse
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
    with open(config_filepath) as f:
        file_content = f.read()

    config_file_hash = hashlib.md5(file_content.encode("utf-8")).hexdigest()
    query_config = json.loads(file_content)
    query_definitions = create_query_definitions(query_configs=query_config)

    # start Vast.AI clusters tagging_cluster, embedding_cluster
    # configure LoadBalancer (tagging, embedding)

    clear_queries.fn()
    ingestion_futures: List[PrefectFuture] = []
    for query_definition in query_definitions:
        process_futures = process_query.submit(
            out_path=out_path,
            config_file_hash=config_file_hash,
            query_definition=query_definition,
            start_date=start_date,
            end_date=end_date,
        )
        ingestion_futures.extend(process_futures)

    for ingestion_future in as_completed(ingestion_futures):
        try:
            ingestion_future.result()
        except Exception:
            logger.exception("Error processing {ingestion_future}")

    # clean up LoadBalancer
    # Clean up Vast.AI clusters tagging_cluster, embedding_cluster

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
