import datetime
import json
from typing import List

from loguru import logger
from prefect import flow, task

from models import QueryDefinition, QueryExecutionSpecification, Post, QueryResults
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
                query=query_configs.get("booleanQuery"),
                # TODO using defaults now, may want to specify in config
            ),
            start_date=start_date,
            end_date=end_date,
        )
        for query_config in query_configs
    ]


@task
def run_queries(query_specs: List[QueryExecutionSpecification]) -> List[QueryResults]:
    result: List[QueryResults] = list()
    for query_spec in query_specs:
        bw_manager = BWExtractor(query_spec)
        result.append(
            QueryResults(
                query_spec=query_spec,
                posts=bw_manager.extract_posts()
            )
        )
    return result


@task
def write_posts(query_results: QueryResults, batch_size: int) -> None:
    if len(query_results.posts) == 0:
        return
    filename_base = (
        f"posts-{query_results.query_spec.query.name}-"
        f"{query_results.query_spec.start_date.isoformat()}-"
        f"{query_results.query_spec.end_date.isoformat()}-"
    )
    for i in range(0, len(query_results.posts), batch_size):
        filename = filename_base + f"{i:04}.jsonl"
        with open(filename, "w") as f:
            for post in query_results.posts[i:i + batch_size]:
                f.write(post.model_dump_json(exclude={"query_exec"}))
                f.write("\n")


@flow
def pipeline(start_date: datetime.date, end_date: datetime.date):
    query_specs = create_query_specs()
    query_results = run_queries(query_specs)
    write_posts.map(query_results)


def main():
    start_date = datetime.date.today() - datetime.timedelta(days=2)
    end_date = datetime.date.today()
    pipeline(start_date, end_date)


if __name__ == "__main__":
    main()
