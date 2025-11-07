from pathlib import Path
from typing import List

from loguru import logger
from prefect import task
from prefect.artifacts import create_markdown_artifact

from flows._utils import _create_artifact_key_base
from models import GPUServer
from services.embed import conduct_embedding
from services.file_storage import read_chunked_documents_batch, write_chunked_documents
from services.vast.distribute import pick


@task(tags=["embedding-server"], retries=3, task_run_name="embed-{documents_file}")
def embed_posts(
    out_path: Path,
    config_file_hash: str,
    documents_file: Path,
    embed_servers: List[GPUServer],
):
    chunked_documents_batch = read_chunked_documents_batch(documents_file)

    artifact_key_base = _create_artifact_key_base(
        chunked_documents_batch.query_definition.marketplace,
        chunked_documents_batch.batch_nr,
    )

    embedding_server = pick(embed_servers)

    create_markdown_artifact(
        f"""
    # Starting Embedding

    *Marketplace*: {chunked_documents_batch.query_definition.marketplace}
    *Batch*: {chunked_documents_batch.batch_nr}
    *Batch Size*: {chunked_documents_batch.nr_posts}
    *Embedding Server*: {embedding_server.instance_id}
    *IP Address*: {embedding_server.public_ipaddr}
            """,
        key=artifact_key_base + "embedding-started",
        description="Tagging Finished, Starting Embedding",
    )

    embedded_documents = conduct_embedding(
        chunked_documents_batch.chunked_documents,
        embedding_server.get_url_for_port(11434),
    )
    del chunked_documents_batch.chunked_documents

    logger.info(
        "Received embeddings from server {instance_id} "
        "for tagging of posts file {posts_filepath}",
        instance_id=embedding_server.instance_id,
        posts_filepath=documents_file,
    )

    filepath = write_chunked_documents(
        out_path,
        chunked_documents_batch.query_definition,
        config_file_hash,
        embedded_documents,
        "embedded",
        chunked_documents_batch.batch_nr,
    )

    create_markdown_artifact(
        f"""
    # Embedding Finished

    *Output file*: {filepath.name}
            """,
        key=f"{artifact_key_base}embedding-finished",
        description="Tagging Finished",
    )

    return filepath
