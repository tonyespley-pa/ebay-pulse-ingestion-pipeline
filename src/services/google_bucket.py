from pathlib import Path
from typing import Optional

import datetime
import multiprocessing as mp

import zstandard
from loguru import logger
from google.cloud import storage

from models import TaggingResultsBatch
from settings import settings

# singleton pattern with semaphore
_GOOGLE_CLIENT: Optional[storage.Client] = None
_LOCK = mp.Lock()


def get_google_client() -> storage.Client:
    global _GOOGLE_CLIENT
    with _LOCK:
        if _GOOGLE_CLIENT is None:
            _GOOGLE_CLIENT = storage.Client()

    return _GOOGLE_CLIENT


def read_from_gcs(blob_name) -> bytes:
    """Read a blob from GCS using file-like IO"""

    client = get_google_client()
    bucket = client.bucket(settings.GOOGLE_BUCKET_NAME)
    blob = bucket.blob(blob_name)

    try:
        with blob.open("rb") as f:
            return f.read()
    except Exception as e:
        logger.error(
            "Failed to read from GCS bucket '{bucket}' blob '{blob_name}': {error}",
            bucket=settings.GOOGLE_BUCKET_NAME,
            blob_name=blob_name,
            error=str(e),
        )
        raise


def write_to_gcs(blob_name, data: bytes):
    """Write a blob to GCS using file-like IO"""

    client = get_google_client()
    bucket = client.bucket(settings.GOOGLE_BUCKET_NAME)
    blob = bucket.blob(blob_name)

    with blob.open("wb") as f:
        f.write(data)


def get_blob_names(prefix: str = "") -> list[str]:
    """Lists all the blobs in the bucket."""
    client = get_google_client()
    blobs = client.list_blobs(settings.GOOGLE_BUCKET_NAME, prefix=prefix)
    return [blob.name for blob in blobs]


def delete_blob(blob_name):
    """Deletes a blob from the bucket."""
    client = get_google_client()
    bucket = client.bucket(settings.GOOGLE_BUCKET_NAME)
    blob = bucket.blob(blob_name)
    generation_match_precondition = None

    blob.reload()  # Fetch blob metadata to use in generation_match_precondition.
    generation_match_precondition = blob.generation

    blob.delete(if_generation_match=generation_match_precondition)

    print(f"Blob {blob_name} deleted.")


def create_blob_name(filepath: Path) -> str:
    """
    Write chunked documents to Google Cloud Storage bucket.
    Returns:
        str: The blob name (path) in GCS
    """
    today_str = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    file_name = str(filepath.name)
    file_parent_name = filepath.parent.name

    if file_name.startswith("posts") or file_name.startswith("embedded-embedded-posts"):
        blob_name = f"{today_str}/{file_parent_name}/01-raw/{file_name}"
    elif file_name.startswith("tagged"):
        blob_name = f"{today_str}/{file_parent_name}/02-tagged/{file_name}"
    elif file_name.startswith("embedded"):
        blob_name = f"{today_str}/{file_parent_name}/03-embedded/{file_name}"
    elif file_name.startswith("transformed"):
        blob_name = f"{today_str}/{file_parent_name}/04-transformed/{file_name}"
    else:
        raise ValueError(f"Unexpected filepath name: {file_name}")
    return blob_name


def decompress_data(compressed_data: bytes) -> bytes:
    with zstandard.ZstdDecompressor().stream_reader(compressed_data) as decompressor:
        return decompressor.read()


def read_chunked_documents_from_gcs(
    blob_name: str,
) -> TaggingResultsBatch:
    """
    Read chunked documents from Google Cloud Storage bucket.
    Args:
        blob_name: Name of the blob to read

    Returns:
        TaggingResultsBatch: The deserialized batch
    """

    # Download compressed data
    try:
        compressed_data = read_from_gcs(blob_name)
    except Exception as e:
        logger.error(
            "Failed to read from GCS bucket '{bucket}' blob '{blob_name}': {error}",
            bucket=settings.GOOGLE_BUCKET_NAME,
            blob_name=blob_name,
            error=str(e),
        )
        raise

    batch_json = decompress_data(compressed_data)
    return TaggingResultsBatch.model_validate_json(batch_json)
