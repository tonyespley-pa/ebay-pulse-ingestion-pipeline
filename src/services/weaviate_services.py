from typing import List, Optional, overload

import multiprocessing as mp
from genie_flow_invoker.invoker.weaviate.client import WeaviateClientFactory
from genie_flow_invoker.invoker.weaviate.persist import WeaviatePersistor

from genie_flow_invoker.doc_proc import ChunkedDocument
from settings import settings

# singleton pattern with semaphore
_WEAVIATE_CLIENT_FACTORY: Optional[WeaviateClientFactory] = None
_LOCK = mp.Lock()

def get_weaviate_client_factory() -> WeaviateClientFactory:
    global _WEAVIATE_CLIENT_FACTORY
    with _LOCK:
        if _WEAVIATE_CLIENT_FACTORY is None:
            _WEAVIATE_CLIENT_FACTORY = WeaviateClientFactory(
                config={
                    "http_host": settings.WEAVIATE_HTTP_HOST,
                    "http_port": settings.WEAVIATE_HTTP_PORT,
                    "http_secure": settings.WEAVIATE_HTTP_SECURE,
                    "grpc_host": settings.WEAVIATE_GRPC_HOST,
                    "grpc_port": settings.WEAVIATE_GRPC_PORT,
                    "grpc_secure": settings.WEAVIATE_GRPC_SECURE,
                }
            )
    return _WEAVIATE_CLIENT_FACTORY

def persist_into_weaviate(chunked_documents: List[ChunkedDocument], tenant_name: Optional[str] = None):
    _client_factory = get_weaviate_client_factory()
    persistor = WeaviatePersistor(
        client_factory=_client_factory,
        processor_params={"collection_name": settings.WEAVIATE_COLLECTION}
    )

    for doc in chunked_documents:
        try:
            if tenant_name:
                persistor.persist_document(
                    document=doc,
                    tenant_name=tenant_name
                )
            else:
                persistor.persist_document(doc)
        except Exception as e:
            print(f"Error persisting document {doc.filename}: {e}")

    print(f"Successfully persisted {len(chunked_documents)} documents to Weaviate")

    if _client_factory._client is not None:
        _client_factory._client.close()