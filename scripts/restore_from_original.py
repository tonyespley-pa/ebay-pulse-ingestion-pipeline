

## this script restores values from the RawProperties field in the original file by mapping on the file name
from loguru import logger
import argparse
import sys
from pathlib import Path
import re

from tqdm import tqdm
import zstandard


# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from models import QueryResultsBatch
from flows.google_bucket import read_from_google
from services.google_bucket import get_blob_names
from services.file_storage import write_chunked_documents


def find_original_file(filename : str, folder: Path) -> Path:
    """
    Given a filename, find all possible original files in a folder.
    
    Args:
        filename: The name of the file to map.
        folder: The folder in which to search for original files.
    
    Returns:
        A list of Paths to the corresponding original files.
    
    """

    hash_pattern = r'([0-9a-f]{32}-.+)$'
    match = re.search(hash_pattern, filename)
    
    if not match:
        raise ValueError(f"Filename doesn't match expected pattern with hash: {filename}")
    
    suffix_with_hash = match.group(1)
    
    # Search for all files in the folder that end with the same hash and suffix
    corresponding_files = list(folder.glob(f"*-{suffix_with_hash}"))
    
    if not corresponding_files:
        raise FileNotFoundError(f"No corresponding original files found for: {filename}")
    
    original_files = []
    for corresponding_file in corresponding_files:
        # start with prefix 'posts' or embedded-embedded-posts
        if corresponding_file.name.startswith("posts") or corresponding_file.name.startswith("embedded-embedded-posts"):
            original_files.append(corresponding_file)
            
    if len(original_files) == 1:
        return original_files[0]
    elif len(original_files) == 0:
        raise FileNotFoundError(f"No original files found starting with 'posts' or 'embedded-embedded-posts' for: {filename}")
    else: 
        raise ValueError(f"Multiple original files found for: {filename}, files: {original_files}")


def decompress_data(compressed_data: bytes) -> bytes:
    with zstandard.ZstdDecompressor().stream_reader(compressed_data) as decompressor:
        return decompressor.read()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Input folder containing JSON files.")
    parser.add_argument("--output", required=True, help="Output folder for restored JSON files.")
    parser.add_argument("--filter_path", required=True, help="the path to the files in the blob.")
    args = parser.parse_args()

    input_folder = Path(args.input)
    output_folder = Path(args.output)
    filter_path = Path(args.filter_path)

    # take an existing file from the google bucket

    blob_names = get_blob_names(prefix=str(filter_path))
    if blob_names == []:
        logger.debug(f"No blobs found with prefix: {filter_path}")
        sys.exit(0)
    # prefix: 2025-11-11/04-transformed/
    for blob_name in tqdm(blob_names, desc="Processing blobs"):
        # Extract just the filename from the blob path
        blob_filename = Path(blob_name).name
        
        # find the original file in the input folder
        try:
            original_file_path = find_original_file(blob_filename, folder=input_folder)
        except (ValueError, FileNotFoundError) as e:
            logger.error(f"Error processing {blob_filename}: {e}")
            continue
        logger.info(f"Restoring from original file: {original_file_path.name} for blob: {blob_name}")


        # decompress the file, read it and load it
        decompressed_data = decompress_data(original_file_path.read_bytes())
        query_results_batch = QueryResultsBatch.model_validate_json(decompressed_data)
        original_posts = query_results_batch.posts

        chunked_documents_batch, _ = read_from_google.fn(blob_name=blob_name)
        chunked_documents = chunked_documents_batch.chunked_documents

        # assume ordered mapping
        for chunked_document, original_post in zip(chunked_documents, original_posts, strict=True):
            if str(chunked_document.document_metadata.get("post_id")) == str(original_post.post_id):

                # restore from that file
                title = original_post.raw_properties.get("title")
                chunked_document.document_metadata["title"] = title
                logger.debug(f"Restored title for post_id {original_post.post_id} from original file, with title: {title}.")
            else:
                logger.warning(
                    f"Post ID mismatch for blob {blob_name}: "
                    f"chunked_document post_id {chunked_document.document_metadata.get('post_id')} != original_post post_id {original_post.post_id}"
                )

        write_chunked_documents(
            path=output_folder,
            query_definition=chunked_documents_batch.query_definition,
            query_config_file_hash=chunked_documents_batch.query_config_file_hash,
            chunked_documents=chunked_documents,
            prefix="transformed_with_title",
            batch_number=chunked_documents_batch.batch_nr
        )



