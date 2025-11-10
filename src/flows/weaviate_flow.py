import datetime
from pathlib import Path
from typing import Optional

from loguru import logger
from prefect import task

import sys
sys.path.append(str(Path(__file__).resolve().parent.parent)) # need to run as script
from services.google_bucket import read_chunked_documents_from_gcs
from services.weaviate_services import persist_into_weaviate
from services.file_storage import read_chunked_documents_batch


@task
def persist_to_weaviate_from_file(
    chunked_documents_filepath: Path,
    batch_size: int = 1000,
    tenant_name: Optional[str] = None
) -> dict:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    tagging_result_batch = read_chunked_documents_batch(chunked_documents_filepath)
    chunked_documents = tagging_result_batch.chunked_documents
    persist_into_weaviate(
        chunked_documents=chunked_documents,
        batch_size=batch_size,
        tenant_name=tenant_name
    )
    persisting_summary = {
        "filepath": str(chunked_documents_filepath),
        "nr_objects": len(chunked_documents),
        "duration_seconds": (
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    }
    logger.info(
        "Persisting {nr_objects} objects from '{filepath}' "
        "into Weaviate took {duration_seconds} seconds",
        **persisting_summary,
    )
    return persisting_summary

@task
def persist_to_weaviate_from_google(
    blob_name: str,
    batch_size: int = 1000,
    tenant_name: Optional[str] = None
) -> dict:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    tagging_result_batch = read_chunked_documents_from_gcs(blob_name)
    chunked_documents = tagging_result_batch.chunked_documents
    persist_into_weaviate(
        chunked_documents=chunked_documents,
        batch_size=batch_size,
        tenant_name=tenant_name
    )
    persisting_summary = {
        "filepath": blob_name,
        "nr_objects": len(chunked_documents),
        "duration_seconds": (
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    }
    logger.info(
        "Persisting {nr_objects} objects from '{filepath}' "
        "into Weaviate took {duration_seconds} seconds",
        **persisting_summary,
    )
    return persisting_summary
