import datetime
import hashlib
import json
import sys
import time
from typing import List, Dict

import pytimeparse
import zstd
from loguru import logger
from prefect import flow, task
from prefect.runtime import task_run

from models import QueryDefinition, QueryExecutionSpecification, QueryResults, QueryResultsBatch
from services.brandwatch import BWExtractor


_MAX_BW_PARALLEL = 8

@task
def create_query_specs(
        query_configs: List[Dict],
        start_date: datetime.date,
        end_date: datetime.date,
) -> List[QueryExecutionSpecification]:
    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))

    return [
        QueryExecutionSpecification(
            query = QueryDefinition(
                marketplace=query_config.get("name"),
                query=query_config.get("booleanQuery"),
                # TODO using defaults now, may want to specify in config
            ),
            start_date=start_date,
            end_date=end_date,
        )
        for query_config in query_configs
    ]


def single_query_name() -> str:
    return f"run_single_query '{task_run.parameters['query_spec'].query.marketplace}'"


@task(persist_result=False, task_run_name=single_query_name)
def run_single_query(
        query_spec: QueryExecutionSpecification,
        query_number: int,
        settle_time: int,
) -> QueryResults:
    logger.info(
        "Running query for marketplace '{marketplace}'",
        marketplace=query_spec.query.marketplace,
    )
    bw_manager = BWExtractor(query_spec, query_number)
    logger.debug(
        "Created BW Extractor;query number {query_number}, waiting to let this settle",
        query_number=query_number,
    )
    time.sleep(settle_time)
    return QueryResults(
        query_spec=query_spec,
        posts=bw_manager.extract_posts(),
    )


def write_posts_name() -> str:
    marketplace = task_run.parameters['query_results'].query_spec.query.marketplace
    return f"write-posts-{marketplace}"


@task(task_run_name="writing '{path}'")
def write_posts(
        path: str,
        query_config_file: str,
        query_config_file_hash: str,
        query_results: QueryResults,
        batch_size: int,
) -> None:
    if len(query_results.posts) == 0:
        logger.warning(
            "There are no Posts for query '{query_name}' "
            "between {start_date} and {end_date}",
            query_name=query_results.query_spec.query.marketplace,
            start_date=query_results.query_spec.start_date,
            end_date=query_results.query_spec.end_date,
        )
        return

    nr_batches = -(len(query_results.posts) // -batch_size)  # ceil integer fraction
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
            posts=query_results.posts[(i * batch_size): ((i+1) * batch_size)]
        )
        with open(path + filename + ".zst", "wb") as f:
            batch_json = result_batch.model_dump_json(exclude={"query_spec": {"windows"}})
            batch_json_compressed = zstd.compress(batch_json.encode("utf-8"))
            f.write(batch_json_compressed)


@flow
def pipeline(
        filename:str,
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
    queries_specs = queries_specs_future.result()

    running_queries = set()
    write_futures = []
    for qs_idx, qs in enumerate(queries_specs):
        # if at capacity, wait till we have one or more new slots
        while len(running_queries) >= _MAX_BW_PARALLEL:
            completed = {f for f in running_queries if f.state.is_completed()}
            if completed:
                running_queries = running_queries - completed
            else:
                time.sleep(1)

        result_future = run_single_query.submit(
            query_spec=qs,
            query_number=qs_idx % _MAX_BW_PARALLEL,
            settle_time=1200 + ((qs_idx % _MAX_BW_PARALLEL) * 300),
        )
        running_queries.add(result_future)

        write_futures.append(
            write_posts.submit(
                path="output/",
                query_config_file=filename,
                query_config_file_hash=config_file_hash,
                query_results=result_future,
                batch_size=1000,
            )
        )

    # Drain running queries
    for running in running_queries:
        running.result()

    # Drain all writes
    for wf in write_futures:
        wf.result()


def main(since: str):
    since_seconds = pytimeparse.parse(since)
    end_date = datetime.date.today()
    start_date = end_date - datetime.timedelta(seconds=since_seconds)
    pipeline("query_list.json", start_date, end_date)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2d")
