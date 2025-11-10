import sys
from pathlib import Path

# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import argparse
from loguru import logger

from models import ChunkedDocumentsBatch
from services.file_storage import read_chunked_documents_batch, write_chunked_documents
from transform_chunked_doc import transform_to_old_schema


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Add simhash to chunked documents in JSON files.")
    parser.add_argument("--input", required=True, help="Input folder containing JSON files.")
    parser.add_argument("--output", required=True, help="Output folder for transformed JSON files.")
    args = parser.parse_args()

    input_folder = Path(args.input)
    output_folder = Path(args.output)
    output_folder.mkdir(parents=True, exist_ok=True)
    
    logger.debug(f"Reading from {input_folder} and writing to {output_folder}")
    for file_path in input_folder.glob("*.json.zst"):
        try:
            chunked_documents_batch = ChunkedDocumentsBatch.model_validate(read_chunked_documents_batch(file_path))
        except ValueError as e:
            logger.error(f"Error processing file {file_path}: {e}")
            continue
        transformed_docs = []
        for doc in chunked_documents_batch.chunked_documents:
            try:
                transformed_docs.append(transform_to_old_schema(doc))    
            except ValueError as e:
                logger.warning(f"Error transforming document {doc.filename} in file {file_path}: {e}")
                continue
        write_chunked_documents(
            path=output_folder,
            query_definition=chunked_documents_batch.query_definition,
            query_config_file_hash=chunked_documents_batch.query_config_file_hash,
            chunked_documents=transformed_docs,
            prefix="transformed_old_schema",
            batch_number=chunked_documents_batch.batch_nr
        )