## this script restores values from the RawProperties field in the original file by mapping on the file name
from io import BytesIO
import datetime
from loguru import logger
import argparse
import sys
from pathlib import Path
import re

from tqdm import tqdm
import zstandard

# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from models import ChunkedDocumentsBatch, QueryResultsBatch
from services.google_bucket import decompress_data, get_blob_names, read_from_gcs, write_to_gcs
from transform_chunked_doc import transform_chunked_doc


def get_cleaned_filename(filename: str) -> str:
    # in google bucket a blob is named like:
    # <date>/<type_with_nr>/<type>-<cleaned_filename>.json.zst
    # <date>/<type_with_nr>/<type>-<hash>-<marketplace>-<batch_nr>.json.zst
    # i.e: 2025-11-12/03-embedded/embedded-285c12da0666aa142f183f6ce9026b8d-1stDibs-000.json.zst
    # i.e: 2025-11-12/03-embedded/embedded-embedded-posts-285c12da0666aa142f183f6ce9026b8d-1stDibs-001.json.zst
    # i.e: 2025-11-12/03-embedded/embedded-embedded-embedded-285c12da0666aa142f183f6ce9026b8d-1stDibs-001.json.zst
    # expected output: 285c12da0666aa142f183f6ce9026b8d-1stDibs-001.json.zst
    pattern = r"^((embedded|tagged|transformed)-)+(posts-)?"
    cleaned_filename = re.sub(pattern, "", filename)
    return cleaned_filename

def get_raw_blob_paths(filename: str, date: str) -> list[str]:
    "creates the two possible raw blob paths for a given embedded or tagged filename"
    # remove the prefix from something like embedded-285c12da063e4f699a4f3e1f3c6f6e2e- or tagged-
    cleaned_filename = get_cleaned_filename(filename)
    raw_blob_path = [
        f"{date}/01-raw/posts-{cleaned_filename}",
        f"{date}/01-raw/embedded-embedded-posts-{cleaned_filename}"
    ]
    logger.debug(f"raw blob path: {raw_blob_path} from original filename: {filename}")
    return raw_blob_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-blobs", required=True, help="Input blob containing JSON files.")
    parser.add_argument("--embedded-blobs", required=True, help="Output folder for restored JSON files.")
    args = parser.parse_args()

    raw_blobs = Path(args.raw_blobs)
    embedded_blobs = Path(args.embedded_blobs)

    # take an existing file from the google bucket in embedded_blobs
    embedded_blob_names = get_blob_names(prefix=str(embedded_blobs))
    if embedded_blob_names == []:
        logger.debug(f"No blobs found with prefix: {embedded_blobs}")
        sys.exit(0)
    # prefix: 2025-11-12/03-embedded/
    for embedded_blob_name in tqdm(embedded_blob_names, desc="Processing blobs"):
        embedded_blob_filename = Path(embedded_blob_name).name
        raw_blob_paths = get_raw_blob_paths(
            embedded_blob_filename,
            date=str(raw_blobs).split("/")[0]
        )
        logger.debug(f"Processing embedded blob: {embedded_blob_name}, corresponding raw blob: {raw_blob_paths}")
        
        # get the original posts from google
        compressed_raw_blob = None
        for raw_blob_path in raw_blob_paths:
            try:
                compressed_raw_blob = read_from_gcs(raw_blob_path)
            except Exception as e:
                logger.debug(f"Could not read raw blob {raw_blob_path}, trying next blob path")
                continue
            else:
                break
        if compressed_raw_blob is None:
            logger.error(f"Could not find any valid raw blob for embedded blob {embedded_blob_name}, skipping.")
            raise Exception("No valid raw blob found")
        
        raw_batch_json = decompress_data(compressed_raw_blob)
        logger.debug(f"Decompressed raw batch json size: {len(raw_batch_json)} bytes")

        query_results_batch = QueryResultsBatch.model_validate_json(raw_batch_json)
        original_posts = query_results_batch.posts

        raw_batch_json = decompress_data(read_from_gcs(embedded_blob_name))
        chunked_documents_batch = ChunkedDocumentsBatch.model_validate_json(raw_batch_json)

        # assume ordered mapping
        for chunked_document, original_post in zip(
            chunked_documents_batch.chunked_documents, 
            original_posts, strict=True
        ):
            if str(chunked_document.document_metadata.get("post_id")) == str(original_post.post_id):

                # restore from that file
                title = original_post.raw_properties.get("title")
                if chunked_document.document_metadata is None:
                    raise ValueError("document_metadata is None")
                chunked_document.document_metadata["title"] = title
                logger.debug(f"Restored title for post_id {original_post.post_id} from original file, with title: {title}.")
                chunked_document = transform_chunked_doc(chunked_document)
            
            else:
                logger.warning(
                    f"Post ID mismatch for blob {embedded_blob_name}: "
                    f"chunked_document post_id {chunked_document.document_metadata.get('post_id')} != original_post post_id {original_post.post_id}"
                )

        content = zstandard.ZstdCompressor().compress(
            chunked_documents_batch.model_dump_json().encode('utf-8')
        )    

        # create transformed blob name
        today_str = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        cleaned_file_name = get_cleaned_filename(embedded_blob_filename)
        blob_name = f"{today_str}/04-transformed/transformed-{cleaned_file_name}"

        # store to google bucket
        write_to_gcs(blob_name, content)





