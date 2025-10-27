from pathlib import Path

from loguru import logger
from prefect import task


# store to weaviate
@task 
def store_to_weaviate(filepath: Path) -> None:

    logger.info(
        "Storing {nr_tags} tags",
        nr_tags=len(tags),
    )
    # TODO: implement Weaviate storage


# store to clickhouse
@task
def store_to_clickhouse(filepath: Path) -> None:
    logger.info(
        "Storing {nr_posts} posts",
        nr_posts=len(post_batch),
    )
    # TODO: implement ClickHouse storage


@task
def store_to_blob(tagged_posts: list[dict]) -> None:
    logger.info(
        "Storing {nr_tags} tagged posts to blob storage",
        nr_tags=len(tagged_posts),
    )