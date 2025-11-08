from typing import List, Dict

from prefect import task

from models import GPUServer
from services.ha_proxy import setup_servers


@task
def configure_proxy(
        tagging_servers: List[GPUServer],
        embedding_servers: List[GPUServer],
) -> Dict:
    return {
        "tagging_weights": setup_servers("vllm_backend", tagging_servers, 80),
        "embedding_weights": setup_servers("ollama_backend", embedding_servers, 11434),
    }
