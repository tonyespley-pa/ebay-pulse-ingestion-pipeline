
from pathlib import Path
from loguru import logger
from simhash import Simhash
from genie_flow_invoker.doc_proc import ChunkedDocument
from services.file_storage import read_chunked_documents, write_chunked_documents



def add_simhash(chunked_doc: ChunkedDocument) -> ChunkedDocument:
    """
    Transforms a chunked document by adding a simhash.

    Args:
        chunked_docs (ChunkedDocument): The chunked document to be transformed.

    Returns:
        ChunkedDocument: The transformed chunked document with simhash added.
    """
    # Compute the simhash for the document content
    for chunk in chunked_doc.chunks:
        simhash = Simhash(chunk.content)
        if chunk.custom_properties:
            chunk.custom_properties['simhash'] = simhash.value
        else:
            logger.warning("Chunk has no custom_properties to add simhash.")

    return chunked_doc



if __name__ == "__main__":
    import os
    import argparse

    parser = argparse.ArgumentParser(description="Add simhash to chunked documents in JSON files.")
    parser.add_argument("--input", required=True, help="Input folder containing JSON files.")
    parser.add_argument("--output", required=True, help="Output folder for transformed JSON files.")
    args = parser.parse_args()

    input_folder = args.input
    output_folder = args.output
    os.makedirs(output_folder, exist_ok=True)

    for filename in os.listdir(input_folder):
        if filename.endswith(".json.zst"):
            file_path = os.path.join(input_folder, filename)
            tagging_result_batch = read_chunked_documents(file_path)
            chunked_docs = tagging_result_batch.chunked_documents

            transformed_docs = [add_simhash(doc) for doc in chunked_docs]
            output_file_path = os.path.join(output_folder, filename)
            write_chunked_documents(
                path = Path(output_folder),
                query_definition= tagging_result_batch.query_definition,
                query_config_file_hash= tagging_result_batch.query_config_file_hash,
                chunked_documents= transformed_docs,
                batch_number= tagging_result_batch.batch_nr
            )