from pathlib import Path
from typing import List

from loguru import logger
from prefect import task
from prefect.artifacts import create_markdown_artifact

from flows._utils import _create_artifact_key_base
from models import GPUServer
from services.file_storage import read_post_batch, write_chunked_documents
from services.tag import initiate_tagging, wait_for_results
from services.vast.distribute import pick


@task(tags=["tagging-server"], retries=3, task_run_name="tag-{posts_file}")
def tag_posts(
        out_path: Path,
        config_file_hash: str,
        posts_file: Path,
        tag_servers: List[GPUServer],
) -> Path:
    query_batch = read_post_batch(posts_file)

    artifact_key_base = _create_artifact_key_base(
        query_batch.query_definition.marketplace,
        query_batch.batch_nr,
    )

    tag_server = pick(tag_servers)

    logger.info(
        "Selected server {instance_id} for tagging of posts file {posts_filepath}",
        instance_id=tag_server.instance_id,
        posts_filepath=posts_file,
    )

    tagging_processor = initiate_tagging(
        query_batch.posts,
        tag_server.get_url_for_port(80),
    )
    del query_batch.posts  # clear out from memory

    create_markdown_artifact(
        f"""
    # Tagging Started

    *Marketplace*": {query_batch.query_definition.marketplace}
    *Batch*: {query_batch.batch_nr}
    *Batch Size*: {query_batch.nr_posts}
    *Tagging Server*: {tag_server.instance_id}
    *IP Address*: {tag_server.public_ipaddr}
        """,
        key=f"{artifact_key_base}-tagging-started",
        description="Tagging Started",
    )

    try:
        chunked_documents = wait_for_results(tagging_processor)
    except Exception as e:
        create_markdown_artifact(
            f"""
# Tagging failed
The tagging on server {tag_server.instance_id} 
(IP Address {tag_server.public_ipaddr}) failed.

> {e.__class__.__name__}: {str(e)}
            """,
            key=f"{artifact_key_base}-tagging-failed",
            description="Tagging Failed",
        )
        raise e

    logger.info(
        "Received tagged posts from server {instance_id} "
        "for tagging of posts file {posts_filepath}",
        instance_id=tag_server.instance_id,
        posts_filepath=posts_file,
    )

    filepath = write_chunked_documents(
        out_path,
        query_batch.query_definition,
        config_file_hash,
        chunked_documents,
        "tagged",
        query_batch.batch_nr,
    )

    return filepath
