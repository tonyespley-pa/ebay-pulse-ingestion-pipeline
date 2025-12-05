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

    task_runs = {
        "clickhouse": (persist_to_clickhouse_from_file, tagged_posts_file),
        "weaviate": (persist_to_weaviate_from_file, tagged_posts_file),
        "google_bucket_tagged": (persist_to_google, tagged_posts_file),
        "google_bucket_raw": (persist_to_google, raw_posts_file),
    }

    ingestion_futures = {}
    for db_name, task in task_runs.items():
        if db_name in databases:
            func, file_path = task
            if file_path is None:
                raise ValueError(f"{db_name} ingestion requires a valid file path instead of: {file_path}.")
            ingestion_futures[db_name] = func.submit(file_path)
        else:
            ingestion_futures[db_name] = None

    ingestion_results = {}
    for db_name, future in ingestion_futures.items():
        if future is not None:
            try:
                ingestion_results[db_name] = future.result()
            except Exception:
                logger.error(
                    "{db_name} ingestion failed for file {file}",
                    db_name=db_name,
                    file=task_runs[db_name][1],
                )
                ingestion_results[db_name] = None
        else:
            ingestion_results[db_name] = None

    return IngestionSummary(
        tagged_file=tagged_posts_file,
        clickhouse_summary=ingestion_results.get("clickhouse"),
        weaviate_summary=ingestion_results.get("weaviate"),
        google_tagged_bucket_summary=ingestion_results.get("google_bucket_tagged"),
        google_raw_bucket_summary=ingestion_results.get("google_bucket_raw"),
    )
