import asyncio
import datetime
from pathlib import Path
import random
from typing import List, Tuple

from loguru import logger
from prefect import task, flows
from prefect.futures import PrefectFuture, wait, as_completed
from prefect import task
from prefect.futures import PrefectFuture
from prefect.utilities.asyncutils import run_sync_in_worker_thread

from flows.clickhouse import persist_to_clickhouse
from flows.tag import tag_embed_posts
from models import QueryDefinition, TimeWindow, Post, GPUServer
from services.brandwatch import (
    clear_brandwatch_queries,
    create_brandwatch_query,
    extract_posts,
    clear_brandwatch_query,
)
from services.file_storage import write_post_batch
from services.vast.distribute import pick
from settings import settings


def clear_queries() -> None:
    logger.info("Clearing all existing queries from the Brandwatch project")
    clear_brandwatch_queries()


def retrieve_query_batch(
    query_definition: QueryDefinition,
    query_name: str,
    time_window: TimeWindow,
) -> List[Post]:
    logger.info(
        "Starting retrieval for marketplace '{marketplace}', "
        "between {start_date} and {end_date}",
        marketplace=query_definition.marketplace,
        start_date=time_window.start_date.isoformat(),
        end_date=time_window.end_date.isoformat(),
    )
    posts = extract_posts(query_definition, query_name, time_window)
    logger.info(
        "Retrieved {nr_posts} posts for marketplace '{marketplace}', "
        "between {start_date} and {end_date}",
        nr_posts=len(posts),
        marketplace=query_definition.marketplace,
        start_date=time_window.start_date.isoformat(),
        end_date=time_window.end_date.isoformat(),
    )
    return posts


class _QueryProcessor:

    def __init__(
            self,
            out_path: Path,
            query_definition: QueryDefinition,
            config_file_hash: str,
            start_date: datetime.date,
            end_date: datetime.date,
            batch_size: int,
    ):
        self.out_path = out_path
        self.query_definition = query_definition
        self.config_file_hash = config_file_hash
        self.start_date = start_date
        self.end_date = end_date
        self.batch_size = batch_size

    def prepare_query(self) -> str:
        logger.info(
            "Creating query for marketplace '{marketplace}'",
            marketplace=self.query_definition.marketplace,
        )
        query_name = create_brandwatch_query(self.query_definition)

        settle_time = settings.MIN_SETTLE_TIME + random.randint(0, 600)
        logger.info(
            "Letting query for marketplace '{marketplace}' "
            "settle for {settle_time} seconds",
            marketplace=self.query_definition.marketplace,
            settle_time=settle_time,
        )
        run_sync_in_worker_thread(asyncio.sleep, settle_time)
        return query_name

    def tear_down_query(self, query_name: str):
        logger.info(
            "Tearing down query for marketplace '{marketplace}' "
            "with query name '{query_name}'",
            marketplace=self.query_definition.marketplace,
            query_name=query_name,
        )
        clear_brandwatch_query(query_name)

    def retrieve_posts(self, query_name: str, time_window: TimeWindow) -> List[Post]:
        logger.debug(
            "Fetching marketplace '{marketplace}' "
            "time window [{start_date},{end_date}] ",
            marketplace=self.query_definition.marketplace,
            start_date=time_window.start_date.isoformat(),
            end_date=time_window.end_date.isoformat(),
        )
        posts = retrieve_query_batch(
            query_definition=self.query_definition,
            query_name=query_name,
            time_window=time_window,
        )
        logger.debug(
            "Retrieved {nr_posts} posts for marketplace '{marketplace}' "
            "between {start_date} and {end_date}",
            nr_posts=len(posts),
            marketplace=self.query_definition.marketplace,
            start_date=time_window.start_date.isoformat(),
            end_date=time_window.end_date.isoformat(),
        )
        return posts

    def drain_posts(self, posts: List[Post], batch_number: int) -> Path:
        logger.info(
            "Write batch of {batch_size} of {nr_posts} posts "
            "for marketplace '{marketplace}' ",
            batch_size=self.batch_size,
            nr_posts=len(posts),
            marketplace=self.query_definition.marketplace,
        )
        batch = posts[: self.batch_size]
        output_filepath = write_post_batch(
            path=self.out_path,
            query_config_file_hash=self.config_file_hash,
            query_definition=self.query_definition,
            posts=batch,
            batch_number=batch_number,
        )
        del posts[: self.batch_size]
        del batch
        return output_filepath

class _TagEmbedProcessor:
    def __init__(
            self,
            out_path: Path,
            config_file_hash: str,
            tag_servers: List[GPUServer],
            embed_servers: List[GPUServer],
    ):
        self.out_path = out_path
        self.config_file_hash = config_file_hash
        self.tag_servers = tag_servers
        self.embed_servers = embed_servers

    def start_tag_embed(self, posts_filepath: Path) -> PrefectFuture[Path]:
        logger.info(
            "Starting tagging from posts file {posts_filepath}",
            posts_filepath=posts_filepath,
        )
        return tag_embed_posts.submit(
            self.out_path,
            self.config_file_hash,
            posts_filepath,
            self.tag_servers,
            self.embed_servers,
        )

    @staticmethod
    def wait_for_completion(tag_embed_futures: List[PrefectFuture[Path]]) -> List[Path]:
        result: List[Path] = []
        for f in as_completed(tag_embed_futures):
            try:
                tagged_filepath = f.result()
                logger.info(
                    "Obtained tagging results and stored in {tagged_filepath}",
                    tagged_filepath=tagged_filepath,
                )
            except Exception as e:
                logger.error(
                    "Tagging failed with exception: {e}",
                    e=f"{type(e).__name__}: {str(e)}",
                )
            else:
                result.append(tagged_filepath)

        return result


@task(tags=["brandwatch"], persist_result=False, cache_result_in_memory=False)
def ingestion_pipeline(
        out_path: Path,
        query_definition: QueryDefinition,
        config_file_hash: str,
        start_date: datetime.date,
        end_date: datetime.date,
        batch_size: int,
        tag_servers: List[GPUServer],
        embed_servers: List[GPUServer],
) -> Tuple[List[Path], List[Path]]:
    """
    Prepare query and wait for it to settle
    Loop through all time periods for the query and pull every time period
    from Brandwatch.
    Store the raw posts into batches of files.
    Start the tagging process for each and every batch.
    Wait till all tagging is done.
    Return a tuple of file paths: the raw posts and the tagged posts
    """
    query_processor = _QueryProcessor(
        out_path=out_path,
        query_definition=query_definition,
        config_file_hash=config_file_hash,
        start_date=start_date,
        end_date=end_date,
        batch_size=batch_size,
    )
    tagging_processor = _TagEmbedProcessor(
        out_path=out_path,
        config_file_hash=config_file_hash,
        tag_servers=tag_servers,
        embed_servers=embed_servers,
    )

    query_name = query_processor.prepare_query()

    post_batch_filepaths: List[Path] = []
    tagged_file_futures: List[PrefectFuture[Path]] = []
    persist_clickhouse_futures: List[PrefectFuture[dict]] = []

    posts_buffer: List[Post] = []
    batch_number = 0

    time_windows = query_definition.create_time_windows(
        start_date=start_date,
        end_date=end_date,
    )
    for time_window in time_windows:
        posts = query_processor.retrieve_posts(query_name, time_window)
        posts_buffer.extend(posts)
        del posts

        while len(posts_buffer) >= batch_size:
            post_batch_filepath = query_processor.drain_posts(posts_buffer, batch_number)
            post_batch_filepaths.append(post_batch_filepath)
            batch_number += 1

            tagged_file_future = tagging_processor.start_tag_embed(post_batch_filepath)
            tagged_file_futures.append(tagged_file_future)

            persist_clickhouse_future = persist_to_clickhouse.submit(
                chunked_document_filepath=tagged_file_future
            )
            persist_clickhouse_futures.append(persist_clickhouse_future)

    logger.info(
        "Retrieved all posts for marketplace '{marketplace}' "
        "between {start_date} and {end_date}; starting final write process",
        marketplace=query_definition.marketplace,
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
    )
    if posts_buffer:
        post_batch_filepath = query_processor.drain_posts(posts_buffer, batch_number)
        post_batch_filepaths.append(post_batch_filepath)

        tagged_file_future = tagging_processor.start_tag_embed(post_batch_filepath)
        tagged_file_futures.append(tagged_file_future)

    query_processor.tear_down_query(query_name)

    # TODO: we should not wait for tagging to be done here; return the future rather
    # such that the BW query slot is released as soon as possible
    tagged_files = tagging_processor.wait_for_completion(tagged_file_futures)

    return post_batch_filepaths, tagged_files


@task
def tagging_embedding(
        out_path: Path,
        config_file_hash: str,
        tag_servers: List[GPUServer],
        embed_servers: List[GPUServer],
) -> List[Path]:
    tag_embed_processor = _TagEmbedProcessor(
        out_path=out_path,
        config_file_hash=config_file_hash,
        tag_servers=tag_servers,
        embed_servers=embed_servers,
    )

    tagging_futures: List[PrefectFuture[Path]] = []
    for filepath in out_path.glob(f"posts-{config_file_hash}*.zst"):
        time.sleep(random.randrange(2, 8))  # do not stampede
        tagging_futures.append(tag_embed_processor.start_tag_embed(filepath))

    tagged_filepaths = tag_embed_processor.wait_for_completion(tagging_futures)
    return tagged_filepaths
