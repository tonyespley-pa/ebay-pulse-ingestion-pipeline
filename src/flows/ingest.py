import datetime
from pathlib import Path
from typing import List

from loguru import logger

from prefect import task
from prefect.futures import as_completed

from flows.brandwatch import create_brandwatch_query, clear_queries
from models import QueryDefinition
from settings import settings


@task
def ingest_queries(
        config_file_hash: str,
        query_definitions: List[QueryDefinition],
        start_date: datetime.datetime,
        end_date: datetime.datetime,
        posts_filepath: Path,
) -> List[Path]:
    clear_queries.fn()

    posts_files_futures = [
        create_brandwatch_query.submit(
            config_file_hash=config_file_hash,
            query_definition=query_definition,
            start_date=start_date,
            end_date=end_date,
            posts_filepath=posts_filepath,
            batch_size=settings.BATCH_SIZE,
        )
        for query_definition in query_definitions
    ]

    results: List[Path] = []
    for posts_files_completed in as_completed(posts_files_futures):
        try:
            posts_files = posts_files_completed.result()
        except Exception as exc:
            logger.error(
                "Retrieving posts failed with error {error}",
                error=f"{exec.__class__.__name__}: {exc}",
            )
        else:
            results.extend(posts_files)

    return results
