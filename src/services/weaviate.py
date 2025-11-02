from typing import List, Optional, Tuple

import multiprocessing as mp
from weaviate import WeaviateClient, connect_to_local
from genie_flow_invoker.doc_proc import ChunkedDocument
from settings import settings

# singleton pattern with semaphore
_WEAVIATE_CLIENT: Optional[WeaviateClient] = None
_LOCK = mp.Lock()

def get_weaviate_client() -> WeaviateClient:
    global _WEAVIATE_CLIENT
    with _LOCK:
        if _WEAVIATE_CLIENT is None:
            _WEAVIATE_CLIENT = connect_to_local(
                host=settings.WEAVIATE_HOST,
                port=settings.WEAVIATE_PORT,
            )
    return _WEAVIATE_CLIENT


def persist_into_weaviate(chunked_documents: List[ChunkedDocument]):
    client = get_weaviate_client()

    try:
        # Check if the collection exists (created externally)
        if not client.collections.exists(settings.WEAVIATE_COLLECTION):
            raise Exception(
                f"Collection '{settings.WEAVIATE_COLLECTION}' does not exist in Weaviate. "
                "Please create the collection externally before running this script."
            )
        
        # Modern Weaviate client uses collections API
        collection = client.collections.get(settings.WEAVIATE_COLLECTION)
        
        # Prepare documents for batch insertion
        documents = [doc.model_dump() for doc in chunked_documents]
        
        # Insert in batches
        response = collection.data.insert_many(documents)
        
        if response.has_errors:
            for i, error in enumerate(response.errors):
                print(f"Error inserting document {i}: {error}")
            raise Exception(f"Failed to insert some documents. Errors: {response.errors}")
        
        print(f"Successfully persisted {len(chunked_documents)} documents to Weaviate")
        
    except Exception as e:
        print(f"Error persisting documents to Weaviate: {e}")
        raise