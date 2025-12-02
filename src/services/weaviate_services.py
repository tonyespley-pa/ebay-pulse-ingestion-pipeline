from typing import List, Optional, overload
import multiprocessing as mp

from genie_flow_invoker.invoker.weaviate.client import WeaviateClientFactory
from genie_flow_invoker.invoker.weaviate.persist import WeaviatePersistor
from genie_flow_invoker.doc_proc import ChunkedDocument
from loguru import logger
from settings import settings

# singleton pattern with semaphore
_WEAVIATE_PERSISTOR: Optional[WeaviatePersistor] = None
_LOCK = mp.Lock()


def get_weaviate_client_persistor() -> WeaviatePersistor:
    global _WEAVIATE_PERSISTOR
    with _LOCK:
        if _WEAVIATE_PERSISTOR is None:
            _WEAVIATE_PERSISTOR = WeaviatePersistor(
                client_factory=WeaviateClientFactory(
                    config={
                        "http_host": settings.WEAVIATE_HTTP_HOST,
                        "http_port": settings.WEAVIATE_HTTP_PORT,
                        "http_secure": settings.WEAVIATE_HTTP_SECURE,
                        "grpc_host": settings.WEAVIATE_GRPC_HOST,
                        "grpc_port": settings.WEAVIATE_GRPC_PORT,
                        "grpc_secure": settings.WEAVIATE_GRPC_SECURE,
                        "api_key": settings.WEAVIATE_API_KEY,
                    }
                ),
                processor_params={"collection_name": settings.WEAVIATE_COLLECTION},
            )
    return _WEAVIATE_PERSISTOR


def persist_into_weaviate(
    chunked_documents: List[ChunkedDocument],
    batch_size: int,
    tenant_name: Optional[str] = None,
) -> None:
    persistor = get_weaviate_client_persistor()

    try:
        persistor.persist_document(
            document=chunked_documents,
            tenant_name=tenant_name,
            batch_size=batch_size,
        )
        logger.debug(
            "Successfully persisted {nr_documents} documents to Weaviate",
            nr_documents=len(chunked_documents),
        )
    except Exception as e:
        logger.error(
            "Error persisting documents: {error}",
            error=f"{e.__class__.__name__}: {e}",
        )
