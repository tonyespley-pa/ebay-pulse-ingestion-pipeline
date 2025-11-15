from typing import List, Dict

from prefect import task

from models import GPUServer
from services.ha_proxy import setup_servers, remove_servers


@task
def configure_tagging_backend(tagging_servers: List[GPUServer]) -> Dict[str, int]:
    return setup_servers("vllm_backend", tagging_servers, 8000)


@task
def configure_embedding_backend(embedding_servers: List[GPUServer]) -> Dict[str, int]:
    return setup_servers("ollama_backend", embedding_servers, 11434)


@task
def remove_tagging_backend(tagging_servers: List[GPUServer]):
    return remove_servers("vllm_backend", tagging_servers)


@task
def remove_embedding_backend(embedding_servers: List[GPUServer]):
    return remove_servers("ollama_backend", embedding_servers)
