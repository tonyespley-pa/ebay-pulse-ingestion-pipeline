import datetime
import hashlib
import json
import sys
from pathlib import Path
from typing import List, Set, Tuple, Dict

import pytimeparse
from loguru import logger
from prefect import flow
from prefect.futures import PrefectFuture, wait, as_completed
from prefect.task_runners import ConcurrentTaskRunner
from pyexpat.errors import messages

from flows.ingest import (
    clear_queries,
    ingestion_pipeline, tagging_pipeline,
)
from flows.vast import start_processing_cluster, tear_down_processing_cluster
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
        start_date: datetime.date,
        end_date: datetime.date,
) -> Tuple[List[Path], List[Path]]:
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
    clear_queries()

    servers_future = start_processing_cluster.submit(nr_required_gpus=settings.NR_GPUS)

    ingestion_futures = [
        ingestion_pipeline.submit(
            out_path,
            query_definition,
            config_file_hash,
            start_date,
            end_date,
            settings.BATCH_SIZE,
            servers_future,
        )
        for query_definition in query_definitions
    ]

    post_results: List[Path] = []
    tagged_results: List[Path] = []

    for completed_ingestion in as_completed(ingestion_futures):
        try:
            post_filepaths, tagged_filepaths = completed_ingestion.result()
        except Exception as e:
            logger.error(
                "Task failed to run '{task_name}' with id '{task_id}'",
                task_name=getattr(completed_ingestion, "name", "<unknown>"),
                task_id=getattr(completed_ingestion, "task_run_id", "<unknown>"),
            )
            logger.exception(e)
        else:
            post_results.extend(post_filepaths)
            tagged_results.extend(tagged_filepaths)
        finally:
            ingestion_futures.remove(completed_ingestion)
            del completed_ingestion

    return post_results, tagged_results


@flow
def tagging_only_pipeline(
        out_path: Path,
        config_file_hash: str,
) -> List[Path]:
    servers = start_processing_cluster.fn(nr_required_gpus=settings.NR_GPUS)
    tagged_filepaths = tagging_pipeline.fn(
        out_path,
        config_file_hash,
        servers,
    )
    tear_down_processing_cluster.fn(servers)
    return tagged_filepaths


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

def only_tagging_main(config_file_hash: str):
    tagged_filepaths = tagging_only_pipeline(Path("output"), config_file_hash)
    print(tagged_filepaths)

if __name__ == "__main__":
    # main(sys.argv[1] if len(sys.argv) > 1 else "2d")
    only_tagging_main(config_file_hash="285c12da0666aa142f183f6ce9026b8d")
