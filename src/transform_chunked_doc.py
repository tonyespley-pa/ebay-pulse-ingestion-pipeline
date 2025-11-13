from datetime import datetime, timedelta
from genie_flow_invoker.doc_proc import ChunkedDocument
from loguru import logger

_SHARE_MULTIPLIER = 240


def create_new_timestamp(
    original_timestamp: str, delta: timedelta = timedelta(weeks=2)
) -> str:
    "Create a new timestamp by adding delta to original_timestamp, ensuring its in the past"

    new_time = datetime.fromisoformat(original_timestamp.replace("Z", "+00:00")) + delta
    if new_time < datetime.now(tz=new_time.tzinfo):
        return new_time.isoformat().replace("+00:00", "Z")
    else:
        logger.warning(
            f"Timestamp {new_time} is still in the future, reducing delta and retrying."
        )
        return create_new_timestamp(
            original_timestamp=original_timestamp, delta=(delta - timedelta(weeks=1))
        )


def transform_chunked_doc(chunked_doc: ChunkedDocument) -> ChunkedDocument:
    if chunked_doc.document_metadata is not None:
        if isinstance(chunked_doc.document_metadata["publication_timestamp"], str):
            chunked_doc.document_metadata["publication_timestamp"] = (
                create_new_timestamp(
                    chunked_doc.document_metadata["publication_timestamp"]
                )
            )
    nr_chunks = 0
    for chunk in chunked_doc.chunks:
        if chunk.hierarchy_level == 1:
            nr_chunks += 1
            if chunk.embedding is None:
                raise ValueError("Embedding missing in chunk at level 1.")
    reach = chunked_doc.document_metadata.get("reach", 1)
    for chunk in chunked_doc.chunks:
        if chunk.chunk_id is not None:
            if chunk.custom_properties is not None:
                chunk.custom_properties["mentions_share"] = max(
                    int(_SHARE_MULTIPLIER / nr_chunks), 1
                )
                chunk.custom_properties["reach_share"] = max(
                    int(reach * _SHARE_MULTIPLIER / nr_chunks), 1
                )
        else:
            raise ValueError("Chunk ID is None - skipping.")

    chunked_doc.document_metadata.pop("mentions", None)  # remove from document_metadata
    chunked_doc.document_metadata.pop("reach", None)  # remove from document_metadata
    return chunked_doc
