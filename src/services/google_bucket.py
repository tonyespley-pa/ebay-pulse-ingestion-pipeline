from pathlib import Path
from typing import Optional

import datetime
import multiprocessing as mp

import zstandard
from loguru import logger
from google.cloud import storage
from models import ChunkedDocumentsBatch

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

    with blob.open("rb") as f:
        return f.read()

def write_to_gcs(blob_name, data):
    """Write a blob to GCS using file-like IO"""

    client = get_google_client()
    bucket = client.bucket(settings.GOOGLE_BUCKET_NAME)
    blob = bucket.blob(blob_name)

    with blob.open("wb") as f:
        f.write(data)


def get_blob_names(prefix: str = "") -> list[str]:
    """Lists all the blobs in the bucket."""
    client = get_google_client()
    blobs = client.list_blobs(settings.GOOGLE_BUCKET_NAME, prefix = prefix)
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


def write_chunked_documents_to_gcs(
    chunked_documents_filepath: Path
) -> str:
    """
    Write chunked documents to Google Cloud Storage bucket.
    Returns:
        str: The blob name (path) in GCS
    """
    today_str = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    blob_name = str(chunked_documents_filepath.name)
    if blob_name.startswith("raw"):
        blob_name = f"{today_str}/01-raw/{blob_name}"
    elif blob_name.startswith("tagged"):
        blob_name = f"{today_str}/02-tagged/{blob_name}"
    elif blob_name.startswith("embedded"):
        blob_name = f"{today_str}/03-embedded/{blob_name}"
    elif blob_name.startswith("transformed_with_title"):
        blob_name = f"{today_str}/05-transformed_with_title/{blob_name}"
    elif blob_name.startswith("transformed"):
        blob_name = f"{today_str}/04-transformed/{blob_name}"
    else: 
        raise ValueError(f"Unexpected chunked_documents_filepath name: {blob_name}")
    
    data=chunked_documents_filepath.read_bytes()
    try:
        write_to_gcs(blob_name=blob_name, data=data)
    except Exception as e:
        logger.error(
            "Failed to write to GCS bucket '{bucket}' as '{blob_name}': {error}",
            bucket=settings.GOOGLE_BUCKET_NAME,
            blob_name=blob_name,
            error=str(e),
        )
        raise

    logger.info(
        "Successfully wrote {size} bytes to gs://{bucket}/{blob}",
        size=len(data),
        bucket=settings.GOOGLE_BUCKET_NAME,
        blob=blob_name,
    )
    return blob_name


def read_chunked_documents_from_gcs(
    blob_name: str,
) -> ChunkedDocumentsBatch:
    """
    Read chunked documents from Google Cloud Storage bucket.
    Args:
        blob_name: Name of the blob to read
    
    Returns:
        ChunkedDocumentsBatch: The deserialized batch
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

    with zstandard.ZstdDecompressor().stream_reader(compressed_data) as decompressor:
        batch_json = decompressor.read()
    return ChunkedDocumentsBatch.model_validate_json(batch_json)    