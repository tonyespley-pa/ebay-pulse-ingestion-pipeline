import datetime
from pathlib import Path
from typing import Optional

from loguru import logger
from prefect import task

from models import DatabaseInsertSummary
from services.google_bucket import read_chunked_documents_from_gcs
from services.weaviate_services import persist_into_weaviate
from services.file_storage import read_chunked_documents


@task
def persist_to_weaviate_from_file(
    chunked_documents_filepath: Path,
    batch_size: int = 1000,
    tenant_name: Optional[str] = None,
) -> DatabaseInsertSummary:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    tagging_result_batch = read_chunked_documents(chunked_documents_filepath)
    chunked_documents = tagging_result_batch.chunked_documents
    persist_into_weaviate(
        chunked_documents=chunked_documents,
        batch_size=batch_size,
        tenant_name=tenant_name,
    )
    persisting_summary = DatabaseInsertSummary(
        source_file=chunked_documents_filepath,
        nr_rows=len(chunked_documents),
        duration_seconds=(
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    )
    logger.info(
        "Persisting {nr_objects} objects from '{filepath}' "
        "into Weaviate took {duration_seconds} seconds",
        nr_objects=persisting_summary.nr_rows,
        filepath=persisting_summary.source_file,
        duration_seconds=persisting_summary.duration_seconds,
    )
    return persisting_summary


@task
def persist_to_weaviate_from_google(
    blob_name: str,
    batch_size: int = 1000,
    tenant_name: Optional[str] = None,
) -> DatabaseInsertSummary:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    tagging_result_batch = read_chunked_documents_from_gcs(blob_name)
    chunked_documents = tagging_result_batch.chunked_documents
    persist_into_weaviate(
        chunked_documents=chunked_documents,
        batch_size=batch_size,
        tenant_name=tenant_name,
    )
    persisting_summary = DatabaseInsertSummary(
        source_file=blob_name,
        nr_rows=len(chunked_documents),
        duration_seconds=(
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    )
    logger.info(
        "Persisting {nr_rows} objects from '{source_file}' "
        "into Weaviate took {duration_seconds} seconds",
        nr_rows=persisting_summary.nr_rows,
        source_file=persisting_summary.source_file,
        duration_seconds=persisting_summary.duration_seconds,
    )
    return persisting_summary
