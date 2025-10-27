import time
from pathlib import Path

from prefect import task

from models import GPUServer
from services.file_storage import read_post_batch


@task
def tag_posts(posts_file: Path, server: GPUServer) -> Path:
    query_batch = read_post_batch(posts_file)
    return Path(posts_file)
