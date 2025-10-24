import datetime
import gc
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path
from typing import List

import pytimeparse
from loguru import logger
from prefect import flow
from prefect.futures import PrefectFuture, wait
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
        ingestion_pipeline_future = ingestion_pipeline.submit(
            out_path=out_path,
            query_definition=query_definition,
            config_file_hash=config_file_hash,
            start_date=start_date,
            end_date=end_date,
            batch_size=settings.BATCH_SIZE,
        )
        ingestion_futures.append(ingestion_pipeline_future)

    result: List[Path] = []
    iteration = 0
    while len(ingestion_futures) > 0:
        completed, pending = wait(ingestion_futures, timeout=None)
        for completed_future in completed:
            output_files = completed_future.result()
            result.extend(output_files)
            ingestion_futures.remove(completed_future)
            del completed_future
        del completed
        del pending
        gc.collect()  # Force GC after each batch of completions

        # Debug: what's in memory?
        if iteration % 1 == 0:  # Log every iteration
            all_objects = gc.get_objects()
            type_counts = Counter(type(obj).__name__ for obj in all_objects)
            logger.info(
                "After iteration {iter}: {futures_left} futures left, "
                "{obj_count} total objects in memory. "
                "Top types: {top_types}",
                iter=iteration,
                futures_left=len(ingestion_futures),
                obj_count=len(all_objects),
                top_types=type_counts.most_common(10)
            )
        iteration += 1

    return result


def main(since: str):
    since_seconds = pytimeparse.parse(since)
    end_date = datetime.date.today()
    start_date = end_date - datetime.timedelta(seconds=since_seconds)
    output_files = pipeline(
        "query_list_all.json",
        "output",
        start_date,
        end_date,
    )
    print(output_files)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2d")
