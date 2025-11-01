import argparse
from pathlib import Path
from loguru import logger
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
    chunked_doc.document_metadata['mentions'] = 1
    for chunk in chunked_doc.chunks:
        # turn chunkid (0ef20697-5a72-56aa-b888-de64728756da) into a 32 bit integer.
        simhash = int(chunk.chunk_id.replace("-", ""), 16) & 0xFFFFFFFF if chunk.chunk_id is not None else None
        if chunk.custom_properties is not None:
            chunk.custom_properties['simhash'] = simhash

    return chunked_doc



if __name__ == "__main__":


    parser = argparse.ArgumentParser(description="Add simhash to chunked documents in JSON files.")
    parser.add_argument("--input", required=True, help="Input folder containing JSON files.")
    parser.add_argument("--output", required=True, help="Output folder for transformed JSON files.")
    args = parser.parse_args()

    input_folder = Path(args.input)
    output_folder = Path(args.output)
    output_folder.mkdir(parents=True, exist_ok=True)

    print(f"Reading from {input_folder} and writing to {output_folder}")
    for file_path in input_folder.glob("*.json.zst"):
        tagging_result_batch = read_chunked_documents(file_path)
        chunked_docs = tagging_result_batch.chunked_documents

        transformed_docs = [add_simhash(doc) for doc in chunked_docs]
        write_chunked_documents(
            path=output_folder,
            query_definition=tagging_result_batch.query_definition,
            query_config_file_hash=tagging_result_batch.query_config_file_hash,
            chunked_documents=transformed_docs,
            batch_number=tagging_result_batch.batch_nr
        )