import time
from pathlib import Path
from typing import Dict, List

from loguru import logger
from prefect import flow
from prefect.concurrency.sync import concurrency
from prefect.futures import PrefectFuture, as_completed

from flows.ingest import ingest_tagged_posts
from flows.tag import tag_posts
from models import IngestionSummary


@flow(flow_run_name="Tagging directory {input_dir}")
def tag_ingest_directory(
        input_dir: Path,
        tagging_cluster: Dict[str, int],
        embedding_cluster: Dict[str, int],
) -> List[IngestionSummary]:
    with concurrency("tagging-directory", occupy=1):
        ingestion_summaries_futures: List[PrefectFuture[IngestionSummary]] = []
        for i, posts_file in enumerate(input_dir.glob("*.json.zst")):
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
                time.sleep(2)

        ingestion_summaries: List[IngestionSummary] = []
        for ingested_summary_future in as_completed(ingestion_summaries_futures):
            try:
                ingested_summary = ingested_summary_future.result()
            except Exception:
                logger.error("Failed to ingest; ignoring")
                continue
            else:
                ingestion_summaries.append(ingested_summary)

    return ingestion_summaries
