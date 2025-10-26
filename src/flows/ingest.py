import datetime
import random
import re
import time
from pathlib import Path
from typing import List, Dict

import orjson
import zstandard
from loguru import logger
from prefect import task, flow

from models import QueryDefinition, TimeWindow, Post, QueryResultsBatch
from services.brandwatch import (
    clear_brandwatch_queries,
    create_brandwatch_query,
    extract_posts,
    clear_brandwatch_query,
)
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
        time_window: TimeWindow,
) -> List[Post]:
    logger.info(
        "Starting retrieval for marketplace '{marketplace}', "
        "between {start_date} and {end_date}",
        marketplace=query_definition.marketplace,
        start_date=time_window.start_date.isoformat(),
        end_date=time_window.end_date.isoformat(),
    )
    posts = extract_posts(query_definition, time_window)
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


@task(tags=["brandwatch"], persist_result=False, cache_result_in_memory=False)
def ingestion_pipeline(
        out_path: str,
        query_definition: QueryDefinition,
        config_file_hash: str,
        start_date: datetime.date,
        end_date: datetime.date,
        batch_size: int,
) -> List[Path]:
    with QueryContext(query_definition=query_definition):
        settle_time = settings.MIN_SETTLE_TIME + random.randint(0, 600)
        logger.info(
            "Letting query for marketplace '{marketplace}' settle for {settle_time} seconds",
            marketplace=query_definition.marketplace,
            settle_time=settle_time,
        )
        time.sleep(settle_time)

        time_windows = query_definition.create_time_windows(
            start_date=start_date,
            end_date=end_date,
        )
        output_files: List[Path] = []
        post_batch: List[Post] = []
        batch_number = 0

        for time_window in time_windows:
            logger.debug(
                "Going to process time window [{start_date},{end_date}] "
                "for marketplace '{marketplace}'",
                marketplace=query_definition.marketplace,
                start_date=time_window.start_date.isoformat(),
                end_date=time_window.end_date.isoformat(),
            )

            # fetch this time window of posts
            logger.debug(
                "Fetching for marketplace '{marketplace}' "
                "time window [{start_date},{end_date}] ",
                marketplace=query_definition.marketplace,
                start_date=time_window.start_date.isoformat(),
                end_date=time_window.end_date.isoformat(),
            )
            posts = retrieve_query_batch.fn(
                query_definition=query_definition,
                time_window=time_window,
            )
            logger.debug(
                "Retrieved {nr_posts} posts for marketplace '{marketplace}' "
                "between {start_date} and {end_date}",
                nr_posts=len(posts),
                marketplace=query_definition.marketplace,
                start_date=time_window.start_date.isoformat(),
                end_date=time_window.end_date.isoformat(),
            )
            post_batch.extend(posts)
            del posts

            # drain batches onto disk
            while len(post_batch) >= batch_size:
                logger.info(
                    "Write batch of {batch_size} of {nr_posts} posts "
                    "for marketplace '{marketplace}' ",
                    batch_size=batch_size,
                    nr_posts=len(post_batch),
                    marketplace=query_definition.marketplace,
                )
                batch = post_batch[:batch_size]
                output_files.append(
                    write_post_batch(
                        path=out_path,
                        query_config_file_hash=config_file_hash,
                        query_definition=query_definition,
                        posts=batch,
                        batch_number=batch_number,
                    )
                )
                del post_batch[:batch_size]
                del batch
                batch_number += 1

        logger.info(
            "Retrieved all posts for marketplace '{marketplace}' "
            "between {start_date} and {end_date}; starting final write process",
            marketplace=query_definition.marketplace,
            start_date=start_date.isoformat(),
            end_date=end_date.isoformat(),
        )
        if post_batch:
            output_files.append(
                write_post_batch(
                    path=out_path,
                    query_config_file_hash=config_file_hash,
                    query_definition=query_definition,
                    posts=post_batch,
                    batch_number=batch_number,
                )
            )
            del post_batch

    return output_files
