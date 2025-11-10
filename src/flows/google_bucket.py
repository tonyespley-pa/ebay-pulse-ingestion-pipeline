import datetime
from pathlib import Path
from typing import Tuple

from loguru import logger
from prefect import task

from models import ChunkedDocumentsBatch
from services.google_bucket import read_chunked_documents_from_gcs, write_chunked_documents_to_gcs



@task
def persist_to_google(chunked_documents_filepath: Path) -> dict:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    write_chunked_documents_to_gcs(chunked_documents_filepath)
    persisting_summary = {
        "filepath": str(chunked_documents_filepath),
        "duration_seconds": (
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    }
    logger.info(
        "Persisting from '{filepath}' "
        "into Google took {duration_seconds} seconds",
        **persisting_summary,
    )
    return persisting_summary

@task
def read_from_google(blob_name: str) -> Tuple[ChunkedDocumentsBatch, dict]:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    data = read_chunked_documents_from_gcs(blob_name)
    persisting_summary = {
        "blob_name": blob_name,
        "duration_seconds": (
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    }
    logger.info(
        "Reading from '{blob_name}' "
        "from Google took {duration_seconds} seconds",
        **persisting_summary,
    )
    return data, persisting_summary


