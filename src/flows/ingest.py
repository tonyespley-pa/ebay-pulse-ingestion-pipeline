import datetime
import random
import re
import time
from ctypes.wintypes import tagMSG
from pathlib import Path
from typing import List, Dict, Tuple

import orjson
import zstandard
from loguru import logger
from prefect import task, flow
from prefect.futures import PrefectFuture

from flows.tag import tag_posts
from models import QueryDefinition, TimeWindow, Post, QueryResultsBatch, GPUServer
from services.brandwatch import (
    clear_brandwatch_queries,
    create_brandwatch_query,
    extract_posts,
    clear_brandwatch_query,
)
from services.vast.distribute import pick
from settings import settings


def create_query_definitions(query_configs: List[Dict]) -> List[QueryDefinition]:
    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))

    return [
        QueryDefinition(
            marketplace=query_config.get("name"),
            query=query_config.get("booleanQuery"),
            # TODO using defaults now, may want to specify in config
        )
        for query_config in query_configs
    ]


def clear_queries() -> None:
    logger.info("Clearing all existing queries from the Brandwatch project")
    clear_brandwatch_queries()

def create_query(query_definition: QueryDefinition) -> str:
    logger.info(
        "Creating query for marketplace '{marketplace}'",
        marketplace=query_definition.marketplace,
    )
    query_name = create_brandwatch_query(query_definition)
    return query_name


def tear_down_query(query_name: str):
    logger.info(
        "Tearing down query with query name '{query_name}'",
        query_name=query_name,
    )
    clear_brandwatch_query(query_name)


class QueryContext:
    def __init__(self, query_definition: QueryDefinition):
        self.query_definition = query_definition

    def __enter__(self):
        logger.info(
            "Creating query for marketplace '{marketplace}'",
            marketplace=self.query_definition.marketplace,
        )
        return create_brandwatch_query(self.query_definition)

    def __exit__(self, exc_type, exc_val, exc_tb):
        logger.info(
            "Removing query for marketplace '{marketplace}'",
            marketplace=self.query_definition.marketplace,
        )
        clear_brandwatch_query(self.query_definition)


@task(persist_result=False, cache_result_in_memory=False)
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


def write_post_batch(
        path: str,
        query_config_file_hash: str,
        query_definition: QueryDefinition,
        posts: List[Post],
        batch_number: int,
) -> Path:
    marketplace_safe = re.sub(r'[\\/:\s]+', '_', query_definition.marketplace)
    filename = (
        f"posts-{query_config_file_hash}-"
        f"{marketplace_safe}-"
        f"{batch_number:03}.json"
    )
    file_path = Path.joinpath(Path(path), Path(filename))
    logger.info(
        "Writing {nr_posts} to '{file_path}'",
        nr_posts=len(posts),
        file_path=file_path,
    )

    batch = QueryResultsBatch(
        query_config_file_hash=query_config_file_hash,
        run_timestamp=datetime.datetime.now(datetime.timezone.utc),
        query_definition=query_definition,
        output_file=filename,
        batch_nr=batch_number,
        nr_posts=len(posts),
        posts=posts,
    )
    payload = orjson.dumps(batch.model_dump(mode="json"))
    compressor = zstandard.ZstdCompressor()
    batch_json_compressed = compressor.compress(payload)
    compressed_filepath = file_path.parent / (file_path.name + ".zst")
    with open(compressed_filepath, "wb") as f:
        f.write(batch_json_compressed)

    return compressed_filepath


@task
def prepare_query(query_definition: QueryDefinition) -> str:
    query_name = create_query(query_definition)
    settle_time = settings.MIN_SETTLE_TIME + random.randint(0, 600)
    logger.info(
        "Letting query for marketplace '{marketplace}' settle for {settle_time} seconds",
        marketplace=query_definition.marketplace,
        settle_time=settle_time,
    )
    time.sleep(settle_time)
    return query_name


class _Processor:

    def __init__(
            self,
            out_path: str,
            query_definition: QueryDefinition,
            config_file_hash: str,
            query_name: str,
            start_date: datetime.date,
            end_date: datetime.date,
            batch_size: int,
            tag_servers: List[GPUServer],
    ):
        self.out_path = out_path
        self.query_definition = query_definition
        self.config_file_hash = config_file_hash
        self.query_name = query_name
        self.start_date = start_date
        self.end_date = end_date
        self.batch_size = batch_size
        self.tag_servers = tag_servers

    def retrieve_posts(self, time_window: TimeWindow) -> List[Post]:
        logger.debug(
            "Fetching marketplace '{marketplace}' time window [{start_date},{end_date}] ",
            marketplace=self.query_definition.marketplace,
            start_date=time_window.start_date.isoformat(),
            end_date=time_window.end_date.isoformat(),
        )
        posts = retrieve_query_batch.fn(
            query_definition=self.query_definition,
            query_name=self.query_name,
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
        batch = posts[:self.batch_size]
        output_filepath = write_post_batch(
            path=self.out_path,
            query_config_file_hash=self.config_file_hash,
            query_definition=self.query_definition,
            posts=batch,
            batch_number=batch_number,
        )
        del posts[:self.batch_size]
        del batch
        return output_filepath

    def start_tagging(self, posts_filepath: Path) -> PrefectFuture[Path]:
        selected_server = pick(self.tag_servers)
        logger.info(
            "Starting tagging for marketplace '{marketplace}' "
            "from posts file {posts_filepath} on server {server_name}",
            marketplace=self.query_definition.marketplace,
            posts_filepath=posts_filepath,
            server_name=selected_server.server_name,
        )
        tagged_file_future = tag_posts.submit(posts_filepath, selected_server)
        return tagged_file_future


@task(tags=["brandwatch"], persist_result=False, cache_result_in_memory=False)
def ingestion_pipeline(
        out_path: Path,
        query_definition: QueryDefinition,
        config_file_hash: str,
        start_date: datetime.date,
        end_date: datetime.date,
        batch_size: int,
        query_name: str,
        tag_servers: List[GPUServer],
) -> Tuple[List[Path], List[Path]]:
    """
    Loop through all time periods for the query and pull every time period from Brandwatch.
    Store the raw posts into batches of files.
    Start the tagging process for each and every batch.
    Wait till all tagging is done.
    Return a tuple of file paths: the raw posts and the tagged posts
    """
    posts_files: List[Path] = []
    tagged_file_futures: List[PrefectFuture[Path]] = []

    post_batch: List[Post] = []
    batch_number = 0

    processor = _Processor(
        out_path=out_path,
        query_definition=query_definition,
        config_file_hash=config_file_hash,
        query_name=query_name,
        start_date=start_date,
        end_date=end_date,
        batch_size=batch_size,
        tag_servers=tag_servers,
    )

    time_windows = query_definition.create_time_windows(
        start_date=start_date,
        end_date=end_date,
    )
    for time_window in time_windows:
        posts = processor.retrieve_posts(time_window)
        post_batch.extend(posts)
        del posts

        # drain batches onto disk
        while len(post_batch) >= batch_size:
            output_filepath = processor.drain_posts(post_batch, batch_number)
            posts_files.append(output_filepath)
            batch_number += 1

            tagged_file_future = processor.start_tagging(output_filepath)
            tagged_file_futures.append(tagged_file_future)

    logger.info(
        "Retrieved all posts for marketplace '{marketplace}' "
        "between {start_date} and {end_date}; starting final write process",
        marketplace=query_definition.marketplace,
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
    )
    if post_batch:
        output_filepath = processor.drain_posts(post_batch, batch_number)
        posts_files.append(output_filepath)

        tagged_file_future = processor.start_tagging(output_filepath)
        tagged_file_futures.append(tagged_file_future)

    tagged_files = [f.result() for f in tagged_file_futures]

    return posts_files, tagged_files
