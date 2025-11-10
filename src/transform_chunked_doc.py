from datetime import datetime, timedelta
from genie_flow_invoker.doc_proc import ChunkedDocument
from services.file_storage import read_chunked_documents, write_chunked_documents
from loguru import logger


def create_new_timestamp(original_timestamp: str, delta: timedelta = timedelta(weeks=3)) -> str:
    "create a new timestamp by adding delta to original_timestamp, ensuring its in the past"
    
    new_time = datetime.fromisoformat(original_timestamp.replace('Z', '+00:00')) + delta
    if new_time < datetime.now(tz=new_time.tzinfo):
        return new_time.isoformat().replace('+00:00', 'Z')
    else: 
        logger.debug(f"Timestamp {new_time} is still in the future, reducing delta and retrying.")
        return create_new_timestamp(
            original_timestamp=original_timestamp,
            delta = (delta - timedelta(weeks=1))
        )
    
def transform_to_old_schema(chunked_doc: ChunkedDocument) -> ChunkedDocument:
    if chunked_doc.document_metadata is not None:
        if isinstance(chunked_doc.document_metadata['publication_timestamp'], str):
            chunked_doc.document_metadata['publication_timestamp'] = create_new_timestamp(
                chunked_doc.document_metadata['publication_timestamp']
            )
    nr_chunks = len(chunked_doc.chunks)
    reach = chunked_doc.document_metadata.get('reach', 1)
    for chunk in chunked_doc.chunks:
        # turn chunkid (0ef20697-5a72-56aa-b888-de64728756da) into a 32 bit integer.
        if chunk.chunk_id is not None:
            simhash = int(chunk.chunk_id.replace("-", ""), 16) & 0xFFFFFFFF
            if chunk.custom_properties is not None:
                chunk.custom_properties['simhash'] = simhash
                chunk.custom_properties['mentions'] = 1/nr_chunks
                chunk.custom_properties['reach'] = (reach/nr_chunks) # TODO: multiply by 100
        else: 
            raise ValueError("Chunk ID is None, cannot compute simhash.")

    chunked_doc.document_metadata.pop('mentions', None) # remove from document_metadata
    chunked_doc.document_metadata.pop('reach', None) # remove from document_metadata
    return chunked_doc