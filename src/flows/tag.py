from pathlib import Path
from typing import List

from loguru import logger
from prefect import task

from models import GPUServer
from services.file_storage import read_post_batch, write_chunked_documents
from services.tag import initiate_tagging, wait_for_results
from services.vast.distribute import pick


@task(tags=["tagging-server"], retries=3)
def tag_posts(
        out_path: Path,
        config_file_hash: str,
        posts_file: Path,
        servers: List[GPUServer],
) -> Path:
    query_batch = read_post_batch(posts_file)
    server = pick(servers)

    logger.info(
        "Selected server {instance_id} for tagging of posts file {posts_filepath}",
        instance_id=server.instance_id,
        posts_filepath=posts_file,
    )

    tagging_processor = initiate_tagging(query_batch.posts, server.get_url_for_port(80))
    del query_batch.posts  # clear out from memory

    chunked_documents = wait_for_results(tagging_processor)

    logger.info(
        "Received tagged posts from server {instance_id} "
        "for tagging of posts file {posts_filepath}",
        instance_id=server.instance_id,
        posts_filepath=posts_file,
    )

    filepath = write_chunked_documents(
        out_path,
        query_batch.query_definition,
        config_file_hash,
        chunked_documents,
        query_batch.batch_nr,
    )
    return filepath
