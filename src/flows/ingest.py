import datetime
from pathlib import Path
from typing import List

from loguru import logger
from prefect import task
from prefect.futures import PrefectFuture

from models import QueryDefinition, ProcessStatistics
from flows.tag import tag_posts
from flows.clickhouse import persist_to_clickhouse
from services.brandwatch import BrandwatchRetriever
from services.file_storage import write_post_batch
from settings import settings


@task(tags=["brandwatch-queries"])
def process_query(
        out_path: Path,
        config_file_hash: str,
        query_definition: QueryDefinition,
        start_date: datetime.datetime,
        end_date: datetime.datetime,
) -> List[PrefectFuture]:
    logger.info(
        "Starting Processing for marketplace '{marketplace}'",
        marketplace=query_definition.marketplace,
    )

    retriever = BrandwatchRetriever(
        settings.BRANDWATCH_USERNAME,
        settings.BRANDWATCH_TOKEN,
        settings.BRANDWATCH_PROJECT,
        settings.BRANDWATCH_QUERY_NAME,
        settings.BATCH_SIZE,
        query_definition,
        start_date,
        end_date,
    )
    retriever.wait_for_query_completion()

    ingestion_futures: List[PrefectFuture] = []
    while True:
        try:
            batch_number, posts = retriever.get_next_batch()
        except StopIteration:
            retriever.delete_query()

            logger.info(
                "Processing for marketplace '{marketplace}' is done",
                marketplace=query_definition.marketplace,
            )
            break

        posts_batch_file = write_post_batch(
            out_path,
            config_file_hash,
            retriever.query_definition,
            posts,
            batch_number
        )
        tagged_posts_batch_file = tag_posts.submit(
            out_path=out_path,
            config_file_hash=config_file_hash,
            posts_file=posts_batch_file,
        )
        clickhouse_ingestion_future = persist_to_clickhouse.submit(
            chunked_document_filepath=tagged_posts_batch_file,
        )
        ingestion_futures.append(clickhouse_ingestion_future)
        # Weaviate too
        # Google Bucket as well

    return ingestion_futures
