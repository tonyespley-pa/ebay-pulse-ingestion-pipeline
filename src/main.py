import datetime
import gc
import hashlib
import json
import random
import sys
import time
from typing import List, Dict

import pytimeparse
import zstd
from loguru import logger
from prefect import flow, task
from prefect.futures import wait
from prefect.task_runners import ConcurrentTaskRunner

from models import (
    QueryDefinition,
    QueryExecutionSpecification,
    QueryResults,
    QueryResultsBatch,
)
from services.brandwatch import BWExtractor, clear_brandwatch_queries
from settings import settings


@task
def create_query_specs(
    query_configs: List[Dict],
    start_date: datetime.date,
    end_date: datetime.date,
) -> List[QueryExecutionSpecification]:
    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))

    return [
        QueryExecutionSpecification(
            query=QueryDefinition(
                marketplace=query_config.get("name"),
                query=query_config.get("booleanQuery"),
                # TODO using defaults now, may want to specify in config
            ),
            start_date=start_date,
            end_date=end_date,
        )
        for query_config in query_configs
    ]


@task(tags=["brandwatch"])
def clear_queries() -> None:
    clear_brandwatch_queries()


@task(
    persist_result=False,
    task_run_name="query-{marketplace}",
    tags=["brandwatch"],
)
def run_single_query(
    query_spec: QueryExecutionSpecification,
    marketplace: str,
    settle_time: int,
) -> QueryResults:
    logger.info(
        "Setting up query for marketplace '{marketplace}'",
        marketplace=query_spec.query.marketplace,
    )
    bw_manager = BWExtractor(query_spec)
    logger.info(
        "Created BW Extractor for marketplace '{marketplace}', "
        "waiting {settle_time} seconds to let this settle",
        marketplace=marketplace,
        settle_time=settle_time,
    )
    time.sleep(settle_time)
    logger.info(
        "Starting extracting posts for marketplace '{marketplace}'",
        marketplace=marketplace,
    )
    posts = bw_manager.extract_posts()
    bw_manager.clean_up()
    return QueryResults(query_spec=query_spec, posts=posts)


@task(task_run_name="write-posts-{marketplace}")
def write_posts(
    path: str,
    query_config_file: str,
    query_config_file_hash: str,
    query_results: QueryResults,
    marketplace: str,
    batch_size: int,
) -> None:
    # ceil integer fraction
    nr_batches = -(len(query_results.posts) // -batch_size)
    if len(query_results.posts) == 0:
        logger.warning(
            "There are no Posts for marketplace '{marketplace}' "
            "between {start_date} and {end_date}",
            marketplace=query_results.query_spec.query.marketplace,
            start_date=query_results.query_spec.start_date,
            end_date=query_results.query_spec.end_date,
        )
        nr_batches = 1

    filename_base = (
        f"posts-{query_config_file_hash}-"
        f"{query_results.query_spec.query.marketplace}-"
        f"{query_results.query_spec.start_date.isoformat()}-"
        f"{query_results.query_spec.end_date.isoformat()}-"
    )
    result_config = {
        "query_spec": query_results.query_spec,
        "query_config_file": query_config_file,
        "query_config_file_hash": query_config_file_hash,
        "run_timestamp": datetime.datetime.now(),
        "nr_posts": len(query_results.posts),
        "nr_batches": nr_batches,
    }
    for i in range(0, nr_batches):
        filename = filename_base + f"{i:03}.json"
        logger.debug("Writing posts to file {filename}", filename=filename)
        result_batch = QueryResultsBatch(
            **result_config,
            output_file=filename,
            batch_nr=i,
            posts=query_results.posts[
                (i * batch_size) : ((i + 1) * batch_size)  # noqa: E203
            ],
        )
        with open(path + filename + ".zst", "wb") as f:
            batch_json = result_batch.model_dump_json(
                exclude={"query_spec": {"windows"}}
            )
            batch_json_compressed = zstd.compress(batch_json.encode("utf-8"))
            f.write(batch_json_compressed)

    del query_results
    gc.collect()


@flow(task_runner=ConcurrentTaskRunner())
def pipeline(
    filename: str,
    start_date: datetime.date,
    end_date: datetime.date,
) -> None:
    logger.info(
        "Starting pipeline reading from {filename} "
        "between {start_date} and {end_date}",
        filename=filename,
        start_date=start_date,
        end_date=end_date,
    )
    with open(filename) as f:
        file_content = f.read()

    config_file_hash = hashlib.md5(file_content.encode("utf-8")).hexdigest()
    query_config = json.loads(file_content)

    queries_specs_future = create_query_specs.submit(
        query_configs=query_config,
        start_date=start_date,
        end_date=end_date,
    )
    queries_specs: List[QueryExecutionSpecification] = (
        queries_specs_future.result()
    )  # noqa: E501

    clear_query_future = clear_queries.submit()
    clear_query_future.result()

    write_futures = []
    for i, qs in enumerate(queries_specs):
        result_future = run_single_query.submit(
            query_spec=qs,
            marketplace=qs.query.marketplace,
            settle_time=1200 + random.randint(300, 600),
        )

        write_futures.append(
            write_posts.submit(
                path="output/",
                query_config_file=filename,
                query_config_file_hash=config_file_hash,
                query_results=result_future,
                marketplace=qs.query.marketplace,
                batch_size=1000,
            )
        )

        if (i + 1) % settings.DRAIN_EVERY == 0:
            logger.info(
                "Draining at iteration {iteration} or {total_iterations}",
                iteration=i,
                total_iterations=len(queries_specs),
            )
            completed, pending = wait(write_futures, timeout=0)
            for wf in completed:
                wf.result()
            write_futures = list(pending)
            gc.collect()

    # Drain any remaining writes
    for wf in write_futures:
        wf.result()


def main(since: str):
    since_seconds = pytimeparse.parse(since)
    end_date = datetime.date.today()
    start_date = end_date - datetime.timedelta(seconds=since_seconds)
    pipeline("query_list_all.json", start_date, end_date)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2d")
