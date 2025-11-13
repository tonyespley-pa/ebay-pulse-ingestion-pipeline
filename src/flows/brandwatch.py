import datetime
from pathlib import Path
from typing import List

from loguru import logger
from prefect import task

from models import QueryDefinition, Post
from services.brandwatch import BrandwatchRetriever, BrandwatchProjectManager
from services.file_storage import write_post_batch
from settings import settings


@task
def clear_queries() -> None:
    logger.info("Clearing all existing queries from the Brandwatch project")
    project_manager = BrandwatchProjectManager(
        settings.BRANDWATCH_USERNAME,
        settings.BRANDWATCH_TOKEN,
        settings.BRANDWATCH_PROJECT,
    )
    project_manager.clear_all_queries()


@task(tags=["brandwatch-retrieval"], persist_result=False, cache_result_in_memory=False)
def retrieve_posts(
        config_file_hash: str,
        retriever: BrandwatchRetriever,
        posts_filepath: Path,
        batch_size: int,
) -> List[Path]:
    posts_files: List[Path] = []
    posts_buffer: List[Post] = []
    batch_number = 0
    for post in retriever.posts():
        posts_buffer.append(post)
        if len(posts_buffer) < batch_size:
            continue
        logger.info(
            "Write batch of {batch_size} posts for marketplace '{marketplace}'",
            batch_size=batch_size,
            marketplace=retriever.query_definition.marketplace,
        )
        output_filepath = write_post_batch(
            path=posts_filepath,
            query_config_file_hash=config_file_hash,
            query_definition=retriever.query_definition,
            posts=posts_buffer[: batch_size],
            batch_number=batch_number,
        )
        del posts_buffer[: batch_size]

        posts_files.append(output_filepath)
        batch_number += 1

    if len(posts_buffer) > 0:
        final_output_path = write_post_batch(
            path=posts_filepath,
            query_config_file_hash=config_file_hash,
            query_definition=retriever.query_definition,
            posts=posts_buffer,
            batch_number=batch_number,
        )
        posts_files.append(final_output_path)

    return posts_files


@task(tags=["brandwatch-query"], persist_result=False, cache_result_in_memory=False)
def create_brandwatch_query(
        config_file_hash: str,
        query_definition: QueryDefinition,
        start_date: datetime.datetime,
        end_date: datetime.datetime,
        posts_filepath: Path,
        batch_size: int,
) -> List[Path]:
    retriever = BrandwatchRetriever(
        settings.BRANDWATCH_USERNAME,
        settings.BRANDWATCH_TOKEN,
        settings.BRANDWATCH_PROJECT,
        settings.BRANDWATCH_QUERY_NAME,
        query_definition,
        start_date,
        end_date,
    )
    retriever.wait_for_query_completion()

    post_batch_files_future = retrieve_posts.submit(
        config_file_hash=config_file_hash,
        retriever=retriever,
        posts_filepath=posts_filepath,
        batch_size=batch_size,
    )
    try:
        batch_files = post_batch_files_future.result()
    except Exception as exc:
        logger.error(
            "Retrieving posts failed with error {error}",
            error=f"{exec.__class__.__name__}: {exc}",
        )
        raise exc

    retriever.delete_query()
    return batch_files
