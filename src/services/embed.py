from itertools import batched
from typing import List

from genie_flow_invoker.doc_proc import ChunkedDocument

from services.http_session import get_session
from settings import settings


def _embed(contents: List[str], endpoint: str) -> List[List[float]]:
    embed_request = {
        "model": settings.OLLAMA_MODEL,
        "input": contents,
    }
    response = get_session().post(
        url=endpoint,
        json=embed_request,
        timeout=(10, 60),
    )
    response.raise_for_status()
    return response.json()["embeddings"]


def conduct_embedding(
        chunked_documents: List[ChunkedDocument],
        embedding_host: str,
) -> List[ChunkedDocument]:
    posts_content = iter(
        chunk.content
        for document in chunked_documents
        for chunk in document.chunks
        if chunk.hierarchy_level == 1
    )

    embedding_endpoint = f"{embedding_host}/api/embed"
    embeddings: List[List[float]] = []
    for batch in batched(posts_content, settings.EMBEDDING_BATCH_SIZE):
        batch_embeddings = _embed(batch, embedding_endpoint)
        embeddings.extend(batch_embeddings)

    embedding_iter = iter(embeddings)
    for document in chunked_documents:
        for chunk in document.chunks:
            if chunk.hierarchy_level != 1:
                continue
            chunk.embedding = next(embedding_iter)

    return chunked_documents
