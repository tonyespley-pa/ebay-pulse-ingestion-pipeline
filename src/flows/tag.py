from pathlib import Path
from typing import Dict

from loguru import logger
from prefect import task

from services.file_storage import read_post_batch, write_chunked_documents
from services.tag import TaggingProcessor
from settings import settings


@task(tags=["tagging"], task_run_name="Tagging {posts_file}")
def tag_posts(
    posts_file: Path,
    tagging_cluster_weights: Dict[str, int],
    embedding_cluster_weights: Dict[str, int],
) -> Path:
    posts_batch = read_post_batch(posts_file)
    if len(posts_batch.posts) == 0:
        logger.warning(
            "No posts found in posts file {file}, skipping tagging.",
            file=posts_file,
        )
        return write_chunked_documents(
            posts_file.parent,
            posts_batch.query_definition,
            posts_batch.query_config_file_hash,
            [],
            posts_batch.batch_nr,
            prefix="tagged",
        )

    logger.info(
        "Starting tagging for {nr_posts} in file {in_file} "
        "using {nr_tagging_servers} tagging servers "
        "and {nr_embedding_servers} embedding servers.",
        nr_posts=len(posts_batch.posts),
        in_file=posts_file,
        nr_tagging_servers=len(tagging_cluster_weights),
        nr_embedding_servers=len(embedding_cluster_weights),
    )
    processor = TaggingProcessor(
        settings.TAGGING_URL,
        settings.TAGGING_MAX_POLLS,
        settings.TAGGING_POLL_INTERVAL,
    )
    processor.initiate_tagging(posts_batch.posts)
    processor.wait_for_result()
    chunked_documents = processor.parse_results()

    filepath = write_chunked_documents(
        posts_file.parent,
        posts_batch.query_definition,
        posts_batch.query_config_file_hash,
        chunked_documents,
        posts_batch.batch_nr,
        prefix="tagged",
    )
    logger.info(
        "Tagged {nr_posts} posts found in file {in_file} and stored in {out_file}",
        nr_posts=len(posts_batch.posts),
        in_file=posts_file,
        out_file=filepath,
    )
    return filepath


