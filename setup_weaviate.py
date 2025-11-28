import os
from genie_flow_invoker.invoker.weaviate import WeaviatePersistor, WeaviateClientFactory


def create_collections():
    """Create Weaviate collections for classification agent"""

    # Create client factory using Docker Swarm service names
    client_factory = WeaviateClientFactory(
        config={
            "http_host": os.getenv("WEAVIATE_HOST", "weaviate"),
            "http_port": int(os.getenv("WEAVIATE_PORT", "443")),
            "http_secure": True,
            "grpc_host": os.getenv("WEAVIATE_HOST", "weaviate"),
            "grpc_port": int(os.getenv("WEAVIATE_GRPC_PORT", "443")),
            "grpc_secure": True,
        }
    )

    collection = {
        "name": "PostCollection",
        "description": "Collection for social media posts"
    }

    try:
        persistor = WeaviatePersistor(
            client_factory=client_factory,
            processor_params={
                "collection_name": collection["name"],
            },
        )
        
        persistor.create_collection({
            "multi_tenancy": {
                "enabled": False
            }
        })
        print(f"Created collection: {collection['name']}")
    except Exception as e:
        print(f"Collection {collection['name']} creation result: {e}")

    client_factory._client.close()

    print("Weaviate setup completed")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="set up weaviate")
    parser.add_argument("--enable_multi_tenancy", action='store_true', help="Enable multi-tenancy.")
    args = parser.parse_args()
    
    create_collections()
