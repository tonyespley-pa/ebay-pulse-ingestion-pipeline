import datetime
import gc
import hashlib
import json
import random
import sys
import time
from pathlib import Path
from typing import List

import pytimeparse
import zstd
from loguru import logger
from prefect import flow, task
from prefect.futures import wait, PrefectFuture
from prefect.task_runners import ConcurrentTaskRunner

from flows.ingest import (
    clear_queries,
    ingestion_pipeline,
    create_query_definitions,
)
from models import QueryDefinition
from settings import settings


@flow(task_runner=ConcurrentTaskRunner())
def pipeline(
        filename: str,
        out_path: str,
        start_date: datetime.date,
        end_date: datetime.date,
) -> List[Path]:
    logger.info(
        "Starting pipeline reading from {filename} "
        "between {start_date} and {end_date}",
        filename=filename,
        start_date=start_date,
        end_date=end_date,
    )
    with open(filename) as f:
        file_content = f.read()

    config_file_hash = hashlib.md5(file_content.encode("utf-8")).hexdigest()
    query_config = json.loads(file_content)

    query_definitions_future = create_query_definitions.submit(
        query_configs=query_config,
    )
    clear_query_future = clear_queries.submit()

    query_definitions: List[QueryDefinition] = query_definitions_future.result()
    clear_query_future.result()

    ingestion_futures: List[PrefectFuture] = []
    for query_definition in query_definitions:
        ingestion_futures.extend(
            ingestion_pipeline.submit(
                out_path=out_path,
                query_definition=query_definition,
                config_file_hash=config_file_hash,
                start_date=start_date,
                end_date=end_date,
                batch_size=settings.BATCH_SIZE,
            )
        )

    completed, _ = wait(ingestion_futures, timeout=None)
    return [i.result() for i in completed]


def main(since: str):
    since_seconds = pytimeparse.parse(since)
    end_date = datetime.date.today()
    start_date = end_date - datetime.timedelta(seconds=since_seconds)
    pipeline("query_list_all.json", start_date, end_date)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2d")
