import datetime
import hashlib
import json
import time
from typing import List, Dict

import zstd
from loguru import logger
from prefect import flow, task

from models import QueryDefinition, QueryExecutionSpecification, QueryResults, QueryResultsBatch
from services.brandwatch import BWExtractor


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


@task(persist_result=False)
def run_single_query(query_spec: QueryExecutionSpecification) -> QueryResults:
    logger.info(
        "Running query for marketplace '{marketplace}'",
        marketplace=query_spec.query.marketplace,
    )
    bw_manager = BWExtractor(query_spec)
    logger.debug("Created BW Extractor -- waiting to let this settle")
    time.sleep(60)  # let Brandwatch settle with this new query
    return QueryResults(
        query_spec=query_spec,
        posts=bw_manager.extract_posts()
    )


@task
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

    # Start writing as soon as each query finishes; ensure only one extraction at a time
    write_futures = []
    for qs in queries_specs:
        result_future = run_single_query.submit(qs)
        write_futures.append(
            write_posts.submit(
                path="output/",
                query_config_file=filename,
                query_config_file_hash=config_file_hash,
                query_results=result_future,
                batch_size=1000,
            )
        )
        # Block starting the next extraction until this one is done to keep sequential behavior
        result_future.result()

    # Wait for all writes to finish
    for wf in write_futures:
        wf.result()


def main():
    start_date = datetime.date.today() - datetime.timedelta(days=3)
    end_date = datetime.date.today()
    pipeline("query_list.json", start_date, end_date)


if __name__ == "__main__":
    main()
