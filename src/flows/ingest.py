from pathlib import Path

from loguru import logger
from prefect import task

from models import IngestionSummary
from flows.clickhouse import persist_to_clickhouse_from_file
from flows.weaviate_flow import persist_to_weaviate_from_file
from flows.google_bucket import persist_to_google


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
