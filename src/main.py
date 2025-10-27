import datetime
import hashlib
import json
import sys
from pathlib import Path
from typing import List, Set

import pytimeparse
from loguru import logger
from prefect import flow
from prefect.futures import PrefectFuture, wait, as_completed
from prefect.task_runners import ConcurrentTaskRunner

from flows.ingest import (
    clear_queries,
    ingestion_pipeline,
    create_query_definitions, create_query, prepare_query,
)
from flows.vast import start_processing_cluster
from settings import settings


@flow(task_runner=ConcurrentTaskRunner())
def pipeline(
        config_filepath: Path,
        out_path: Path,
        start_date: datetime.date,
        end_date: datetime.date,
) -> List[Path]:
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

    for query_definition in query_definitions:
        prepare_query_future = prepare_query.submit(query_definition)


    ingestion_futures = [
        ingestion_pipeline.submit(
            out_path=out_path,
            query_definition=query_definition,
            config_file_hash=config_file_hash,
            start_date=start_date,
            end_date=end_date,
            batch_size=settings.BATCH_SIZE,
        )
        for query_definition in query_definitions
    ]

    result: List[Path] = []
    for completed_ingestion in as_completed(ingestion_futures):
        try:
            output_files = completed_ingestion.result()
        except Exception as e:
            logger.error(
                "Task failed to run '{task_name}' with id '{task_id}'",
                task_name=getattr(completed_ingestion, "name", "<unknown>"),
                task_id=getattr(completed_ingestion, "task_run_id", "<unknown>"),
            )
            logger.exception(e)
        else:
            result.extend(output_files)
        finally:
            ingestion_futures.remove(completed_ingestion)
            del completed_ingestion

    return result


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
