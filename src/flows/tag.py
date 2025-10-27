import time
from pathlib import Path

from prefect import task

from models import GPUServer


@task
def tag_posts(posts_file: Path, server: GPUServer) -> Path:
    time.sleep(300)
    return Path(posts_file)
