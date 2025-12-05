from pathlib import Path
from typing import Optional

from loguru import logger
from prefect import task

from models import IngestionSummary
from flows.clickhouse import persist_to_clickhouse_from_file
from flows.weaviate_flow import persist_to_weaviate_from_file
from flows.google_bucket import persist_to_google
from params import DataBasesLiteral


@task(tags=["ingesting"], task_run_name="Ingesting {tagged_posts_file}")
def ingest_tagged_posts(
    tagged_posts_file: Path,
    raw_posts_file: Optional[Path] = None,
    databases: set[DataBasesLiteral] = {"clickhouse", "weaviate", "google_bucket_tagged", "google_bucket_raw"},
) -> IngestionSummary:

    clickhouse_future = persist_to_clickhouse_from_file.submit(tagged_posts_file)
    weaviate_future = persist_to_weaviate_from_file.submit(tagged_posts_file)
    google_tagged_files_future = persist_to_google.submit(tagged_posts_file)
    
    google_raw_files_future = None
    if raw_posts_file is not None:
        if "google_bucket_raw" in databases:
            raise ValueError("raw_posts_file must be provided when ingesting to google_bucket_raw")
        google_raw_files_future = persist_to_google.submit(raw_posts_file)

    clickhouse_summary = None
    if "clickhouse" in databases:
        try:
            clickhouse_summary = clickhouse_future.result()
        except Exception:
            logger.error(
                "Clickhouse ingestion failed for tagged posts file {posts_file}",
                posts_file=tagged_posts_file,
            )

    weaviate_summary = None
    if "weaviate" in databases:
        try:
            weaviate_summary = weaviate_future.result()
        except Exception:
            logger.error(
                "Weaviate ingestion failed for tagged posts file {posts_file}",
                posts_file=tagged_posts_file,
            )

    google_tagged_summary = None
    if "google_bucket_tagged" in databases:
        try:
            google_tagged_summary = google_tagged_files_future.result()
        except Exception:
            logger.error(
                "Google ingestion failed for tagged posts file {posts_file}",
                posts_file=tagged_posts_file,
            )

    google_raw_summary = None
    if "google_bucket_raw" in databases and google_raw_files_future is not None:
        try:
            google_raw_summary = google_raw_files_future.result()
        except Exception:
            logger.error(
                "Google ingestion failed for raw posts file {posts_file}",
                posts_file=raw_posts_file,
            )

    return IngestionSummary(
        tagged_file=tagged_posts_file,
        clickhouse_summary=clickhouse_summary,
        weaviate_summary=weaviate_summary,
        google_tagged_bucket_summary=google_tagged_summary,
        google_raw_bucket_summary=google_raw_summary,
    )
