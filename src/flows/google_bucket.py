import datetime
from pathlib import Path
from typing import Tuple

from loguru import logger
from prefect import task

from models import TaggingResultsBatch, BucketStorageSummary
from services.google_bucket import (
    read_chunked_documents_from_gcs,
    create_blob_name,
    write_to_gcs,
)
from settings import settings


@task
def persist_to_google(filepath: Path) -> BucketStorageSummary:
    """Persist chunked documents JSON file to Google Cloud Storage.
    It will automatically create a blob name based on the prefix of
    the filepath and the current date.
    """
    start_time = datetime.datetime.now(datetime.timezone.utc)
    blob_name = create_blob_name(filepath)
    data = filepath.read_bytes()
    try:
        write_to_gcs(blob_name=blob_name, data=data)
    except Exception as e:
        logger.error(
            "Failed to write to GCS bucket '{bucket}' as '{blob_name}': {error}",
            bucket=settings.GOOGLE_BUCKET_NAME,
            blob_name=blob_name,
            error=str(e),
        )
        raise e

    persisting_summary = BucketStorageSummary(
        source_file=filepath,
        duration_seconds=(
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
        size=len(data),
        bucket=settings.GOOGLE_BUCKET_NAME,
        blob=blob_name,
    )
    logger.info(
        "Successfully wrote {size} bytes "
        "from '{source_file}' "
        "to gs://{bucket}/{blob}",
        "in {duration_seconds} seconds",
        size=persisting_summary.size,
        source_file=persisting_summary.source_file,
        bucket=persisting_summary.bucket,
        blob=persisting_summary.blob,
        duration_seconds=persisting_summary.duration_seconds,
    )
    return persisting_summary


@task
def read_from_google(blob_name: str) -> Tuple[TaggingResultsBatch, dict]:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    data = read_chunked_documents_from_gcs(blob_name)
    persisting_summary = {
        "blob_name": blob_name,
        "duration_seconds": (
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    }
    logger.info(
        "Reading from '{blob_name}' from Google took {duration_seconds} seconds",
        blob_name=persisting_summary["blob_name"],
        duration_seconds=persisting_summary["duration_seconds"],
    )
    return data, persisting_summary
