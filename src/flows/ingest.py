import datetime
from pathlib import Path
from typing import List

from loguru import logger
from prefect import task

from models import QueryDefinition, IngestionSummary
from flows.clickhouse import persist_to_clickhouse_from_file
from flows.weaviate_flow import persist_to_weaviate_from_file
from flows.google_bucket import persist_to_google
from services.brandwatch import BrandwatchRetriever
from services.file_storage import write_post_batch
from settings import settings


@task(tags=["brandwatch-queries"], task_run_name="{task_name}")
def extract_query(
    task_name: str,
    out_path: Path,
    config_file_hash: str,
    query_definition: QueryDefinition,
    start_date: datetime.datetime,
    end_date: datetime.datetime,
) -> List[Path]:
    logger.info(
        "Starting {task_name}, marketplace '{marketplace}'",
        task_name=task_name,
        marketplace=query_definition.marketplace,
    )

    try:
        retriever = BrandwatchRetriever(
            settings.BRANDWATCH_USERNAME,
            settings.BRANDWATCH_PASSWORD,
            settings.BRANDWATCH_TOKEN,
            settings.BRANDWATCH_PROJECT,
            settings.BRANDWATCH_QUERY_NAME,
            settings.BATCH_SIZE,
            query_definition,
            start_date,
            end_date,
        )
    except Exception as e:
        logger.error(
            "Failed setting up query {query_name} with error {error}",
            query_name=query_definition.unique_query_name,
            error=f"{e.__class__.__name__}: {e}",
        )
        try:
            retriever.delete_query()
        except Exception as e:
            pass
        raise e

    try:
        retriever.wait_for_query_completion()
    except Exception as e:
        logger.error(
            "Failed to wait for query {query_name} completion with error {error}",
            query_name=query_definition.unique_query_name,
            error=f"{e.__class__.__name__}: {e}",
        )
        try:
            retriever.delete_query()
        except Exception:
            pass
        raise e

    extracted_posts_files: List[Path] = []
    while True:
        try:
            batch_number, posts = retriever.get_next_batch()
        except StopIteration:
            retriever.delete_query()
            logger.info(
                "Querying for marketplace '{marketplace}' is done",
                marketplace=retriever.query_definition.marketplace,
            )
            return extracted_posts_files
        except Exception as e:
            logger.error(
                "Failed downloading a batch from {query_name} with error {error}",
                query_name=query_definition.unique_query_name,
                error=f"{e.__class__.__name__}: {e}",
            )
            try:
                retriever.delete_query()
            except Exception:
                pass
            raise e

        posts_batch_file = write_post_batch(
            out_path,
            config_file_hash,
            retriever.query_definition,
            posts,
            batch_number,
        )
        logger.info(
            "Batch of {nr_posts} posts written to {posts_batch_file}",
            nr_posts=len(posts),
            posts_batch_file=posts_batch_file,
        )
        extracted_posts_files.append(posts_batch_file)


@task(tags=["ingesting"], task_run_name="Ingesting {tagged_posts_file}")
def ingest_tagged_posts(tagged_posts_file: Path, raw_posts_file: Path) -> IngestionSummary:
    clickhouse_future = persist_to_clickhouse_from_file.submit(tagged_posts_file)
    weaviate_future = persist_to_weaviate_from_file.submit(tagged_posts_file)
    google_tagged_files_future = persist_to_google.submit(tagged_posts_file)
    google_raw_files_future = persist_to_google.submit(raw_posts_file)

    try:
        clickhouse_summary = clickhouse_future.result()
    except Exception:
        logger.error(
            "Clickhouse ingestion failed for tagged posts file {posts_file}",
            posts_file=tagged_posts_file,
        )
        clickhouse_summary = None

    try:
        weaviate_summary = weaviate_future.result()
    except Exception:
        logger.error(
            "Weaviate ingestion failed for tagged posts file {posts_file}",
            posts_file=tagged_posts_file,
        )
        weaviate_summary = None

    try:
        google_tagged_summary = google_tagged_files_future.result()
    except Exception:
        logger.error(
            "Google ingestion failed for tagged posts file {posts_file}",
            posts_file=tagged_posts_file,
        )
        google_tagged_summary = None

    try:
        google_raw_summary = google_raw_files_future.result()
    except Exception:
        logger.error(
            "Google ingestion failed for raw posts file {posts_file}",
            posts_file=raw_posts_file,
        )
        google_raw_summary = None

    return IngestionSummary(
        tagged_file=tagged_posts_file,
        clickhouse_summary=clickhouse_summary,
        weaviate_summary=weaviate_summary,
        google_tagged_bucket_summary=google_tagged_summary,
        google_raw_bucket_summary=google_raw_summary,
    )
