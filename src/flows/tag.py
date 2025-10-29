from pathlib import Path
from typing import List

from prefect import task

from models import GPUServer
from services.file_storage import read_post_batch, write_chunked_documents
from services.tag import tag_posts_on_server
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
    chunked_documents = tag_posts_on_server(
        query_batch.posts,
        server.get_url_for_port(80),
    )
    filepath = write_chunked_documents(
        out_path,
        query_batch.query_definition,
        config_file_hash,
        chunked_documents,
        query_batch.batch_nr,
    )
    return filepath
