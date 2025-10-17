import datetime
import json
from typing import List

from loguru import logger
from prefect import flow, task

from models import QueryDefinition, QueryExecutionSpecification, QueryResults
from services.brandwatch import BWExtractor


@task
def create_query_specs(
        filename: str,
        start_date: datetime.date,
        end_date: datetime.date,
) -> List[QueryExecutionSpecification]:
    logger.info("Creating query specs from {filename}", filename=filename)

    with open(filename) as f:
        query_configs = json.load(f)
    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))

    return [
        QueryExecutionSpecification(
            query = QueryDefinition(
                name=query_config.get("name"),
                query=query_config.get("booleanQuery"),
                # TODO using defaults now, may want to specify in config
            ),
            start_date=start_date,
            end_date=end_date,
        )
        for query_config in query_configs
    ]


@task
def run_single_query(query_spec: QueryExecutionSpecification) -> QueryResults:
    logger.info("Running query '{query_name}'", query_name=query_spec.query.name)
    bw_manager = BWExtractor(query_spec)
    return QueryResults(
        query_spec=query_spec,
        posts=bw_manager.extract_posts()
    )


@task
def write_posts(
        path: str,
        query_results: QueryResults,
        batch_size: int,
) -> None:
    if len(query_results.posts) == 0:
        logger.warning(
            "There are no Posts for query '{query_name}' "
            "between {start_date} and {end_date}",
            query_name=query_results.query_spec.query.name,
            start_date=query_results.query_spec.start_date,
            end_date=query_results.query_spec.end_date,
        )
        return

    filename_base = (
        f"posts-{query_results.query_spec.query.name}-"
        f"{query_results.query_spec.start_date.isoformat()}-"
        f"{query_results.query_spec.end_date.isoformat()}-"
    )
    for i in range(0, len(query_results.posts), batch_size):
        filename = filename_base + f"{i:04}.jsonl"
        logger.debug(
            "Writing posts to file {filename}",
            filename=filename,
        )
        with open(path + filename, "w") as f:
            for post in query_results.posts[i:i + batch_size]:
                f.write(post.model_dump_json(exclude={"query_exec"}))
                f.write("\n")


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
    queries_specs_future = create_query_specs.submit(filename, start_date, end_date)
    queries_specs = queries_specs_future.result()

    results_list: List[QueryResults] = [run_single_query(qs) for qs in queries_specs]

    write_futures = [
        write_posts.submit("output/", qr, batch_size=1000)
        for qr in results_list
    ]
    for wf in write_futures:
        wf.result()


def main():
    start_date = datetime.date.today() - datetime.timedelta(days=1)
    end_date = datetime.date.today()
    pipeline("query_list_small.json", start_date, end_date)


if __name__ == "__main__":
    main()
