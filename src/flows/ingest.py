import datetime
import random
import time
from pathlib import Path
from typing import List, Dict, Optional

import zlib
from loguru import logger
from prefect import task, flow
from prefect.concurrency.sync import concurrency
from prefect.futures import PrefectFuture, wait

from models import QueryDefinition, TimeWindow, Post, QueryResultsBatch
from services.brandwatch import (
    clear_brandwatch_queries,
    create_brandwatch_query,
    extract_posts,
    clear_brandwatch_query,
)


@task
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


@task
def clear_queries() -> None:
    clear_brandwatch_queries()


@task
def create_query(query_definition: QueryDefinition):
    return create_brandwatch_query(query_definition)


@task
def retrieve_query_batch(
        query_definition: QueryDefinition,
        time_window: TimeWindow,
) -> List[Post]:
    return extract_posts(query_definition, time_window)


@task
def write_post_batch(
        path: str,
        query_config_file_hash: str,
        query_definition: QueryDefinition,
        posts: List[Post],
        batch_number: int,
) -> Path:
    filename = (
        f"posts-{query_config_file_hash}-"
        f"{query_definition.marketplace.replace(' ', '_')}-"
        f"{batch_number:03}.json"
    )
    file_path = Path.joinpath(Path(path), Path(filename))

    batch = QueryResultsBatch(
        query_config_file_hash=query_config_file_hash,
        run_timestamp=datetime.datetime.now(),
        query_definition=query_definition,
        output_file=filename,
        batch_nr=batch_number,
        nr_posts=len(posts),
        posts=posts,
    )
    batch_json = batch.model_dump_json()
    batch_json_compressed = zlib.compress(batch_json.encode("utf-8"))
    with open(file_path.parent / (file_path.name + ".zst"), "wb") as f:
        f.write(batch_json_compressed)
    return file_path


@task
def clear_query(query_definition: QueryDefinition):
    clear_brandwatch_query(query_definition)



@flow
def ingestion_pipeline(
        out_path: str,
        query_definition: QueryDefinition,
        config_file_hash: str,
        start_date: datetime.date,
        end_date: datetime.date,
        batch_size: int,
):
    def _ingestion_pipeline():
        create_query_future = create_query.submit(query_definition)
        time.sleep(1200 + random.randint(300, 900))
        create_query_future.result()

        time_windows = query_definition.create_time_windows(
            start_date=start_date,
            end_date=end_date,
        )
        output_files: List[Path] = []
        write_futures: List[PrefectFuture] = []
        post_batch: List[Post] = []
        batch_number = 0

        for time_window in time_windows:
            # drain any remaining write tasks
            completed, pending = wait(write_futures, timeout=0)
            for wf in completed:
                output_files.append(wf.result())
            write_futures = list(pending)

            # fetch this time window of posts
            post_batch_future = retrieve_query_batch.submit(
                query_definition=query_definition,
                time_window=time_window,
            )
            post_batch.extend(post_batch_future.result())

            # if we reached batch-size
            while len(post_batch) >= batch_size:
                write_futures.append(
                    write_post_batch.submit(
                        path=out_path,
                        query_config_file_hash=config_file_hash,
                        query_definition=query_definition,
                        posts=post_batch[0:batch_size],
                        batch_number=batch_number,
                    )
                )
                post_batch = post_batch[batch_size:]
                batch_number += 1

        write_futures.append(
            write_post_batch.submit(
                path=out_path,
                query_config_file_hash=config_file_hash,
                query_definition=query_definition,
                posts=post_batch[0:batch_size],
                batch_number=batch_number,
            )
        )

        clear_future = clear_query.submit(query_definition)

        # Drain any remaining writes
        for wf in write_futures:
            output_files.append(wf.result())

        clear_future.result()
        return output_files

    with concurrency("brandwatch", occupy=1):
        return _ingestion_pipeline()
