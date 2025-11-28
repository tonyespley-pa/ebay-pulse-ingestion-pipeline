import time
from pathlib import Path
from typing import Dict, List

from loguru import logger
from prefect import task
from prefect.futures import PrefectFuture, as_completed

from flows.ingest import ingest_tagged_posts
from flows.tag import tag_posts
from models import IngestionSummary


@task(tags=["tagging-directory"], task_run_name="Tagging directory {input_dir}")
def tag_ingest_directory(
        input_dir: Path,
        tagging_cluster: Dict[str, int],
        embedding_cluster: Dict[str, int],
) -> List[IngestionSummary]:
    files = list(input_dir.glob("*.json.zst"))
    logger.info(
        "Starting directory {input_dir} with {nr_files} files",
        input_dir=input_dir,
        nr_files=len(files),
    )

    ingestion_summaries_futures: List[PrefectFuture[IngestionSummary]] = []
    for i, posts_file in enumerate(files):
        if not posts_file.is_file():
            continue

        tagged_posts_future = tag_posts.submit(
            posts_file,
            tagging_cluster,
            embedding_cluster,
        )
        ingested_summary_future = ingest_tagged_posts.submit(
            tagged_posts_future,
            posts_file,
        )
        ingestion_summaries_futures.append(ingested_summary_future)

        # prevent overwhelming infra
        if (i % 5) == 0:
            time.sleep(1)

    logger.info(
        "Submitted {nr_futures} tasks, waiting for completion...",
        nr_futures=len(ingestion_summaries_futures),
    )

    ingestion_summaries: List[IngestionSummary] = []
    completed_count = 0
    failed_count = 0
    for ingested_summary_future in as_completed(ingestion_summaries_futures):
        try:
            ingested_summary = ingested_summary_future.result()
            completed_count += 1
        except Exception as e:
            failed_count += 1
            logger.error(
                "Failed to ingest (failure {nr_failures}): {error_type}: {error_msg}",
                nr_failures=failed_count,
                error_type=type(e).__name__,
                error_msg=str(e),
            )
        else:
            ingestion_summaries.append(ingested_summary)

    logger.info(
        "Directory {input_dir} complete: "
        "{completed_count} succeeded, {failed_count} failed, "
        "{total_count} total",
        input_dir=input_dir,
        completed_count=completed_count,
        failed_count=failed_count,
        total_count=len(ingestion_summaries_futures),
    )
    return ingestion_summaries
