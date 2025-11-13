import argparse
import sys
from pathlib import Path

from loguru import logger

# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from flows.google_bucket import read_from_google
from services.google_bucket import get_blob_names


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Persist chunked documents in JSON files to Google Cloud Storage.")
    parser.add_argument("--filter_path", required=True, help="the path to the files in the blob.")
    parser.add_argument("--BLOBS_TO_READ", required=True, default=10000, help="the number of blobs to read.")
    args = parser.parse_args()

    filter_path = Path(args.filter_path)
    BLOBS_TO_READ = int(args.BLOBS_TO_READ)

    blob_names = get_blob_names(prefix=str(filter_path))
    if blob_names == []:
        logger.info(f"No blobs found with prefix: {filter_path}")
        sys.exit(0)
    logger.info(f"Found {len(blob_names)} blobs with prefix: {filter_path}")
    # 2025-11-10/05-transformed_old_schema/
    for blob_name in blob_names[:BLOBS_TO_READ]:
        logger.info(f"blob_name: {blob_name}")
        chunked_documents, persisting_summary = read_from_google.fn(blob_name=blob_name)
        logger.info(f"Read blob '{blob_name}' with summary: {persisting_summary}")
        logger.info(f"Number of chunked documents: {len(chunked_documents.chunked_documents)}")
        chunked_doc = chunked_documents.chunked_documents[1]
        logger.info(chunked_doc.model_dump_json())  # Print first document as sample