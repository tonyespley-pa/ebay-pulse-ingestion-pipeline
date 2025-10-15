import datetime
from itertools import chain  #, batched
from typing import List, Dict, Any

from loguru import logger
from prefect import flow, task

from models import QueryDefinition, QueryExecutionSpecification, Post
from services.brandwatch import BWExtractor


@task
def create_queries() -> List[QueryDefinition]:
    return [
        QueryDefinition(
            name="eBay",
            query="eBay OR EBAY OR @eBay OR #eBay NOT (site:twitter.com)"
        )
    ]


@task
def create_query_specs(
        query: QueryDefinition,
        start_date: datetime.date,
        end_date: datetime.date,
) -> List[QueryExecutionSpecification]:
    logger.debug(
        "Creating query specs for query '{query_name}' of type '{query_type}'",
        query_name=query.name,
        query_type=type(query),
    )
    windows = query.generate_date_windows(start_date=start_date, end_date=end_date)
    logger.debug(
        "Got {nr_windows} window(s) for query '{query_name}': {windows}",
        nr_windows=len(windows),
        query_name=query.name,
        windows=str(windows),
    )
    return [
        QueryExecutionSpecification(
            query=query,
            start_date=windows[i + 1],
            end_date=windows[i],
        )
        for i in range(0, len(windows) - 1)
    ]


@task
def flatten_specs(specs_lists: List[List[QueryExecutionSpecification]]) -> List[QueryExecutionSpecification]:
    return list(chain(*specs_lists))


@task
def run_query(query_specs: QueryExecutionSpecification) -> List[Post]:
    bw_manager = BWExtractor(query_specs)
    return bw_manager.extract_posts()


@task
def write_post(posts: List[Post]):
    with open("posts.jsonl", "wa") as f:
        for post in posts:
            f.write(post.model_dump_json())
            f.write("\n")


@flow
def pipeline(start_date: datetime.date, end_date: datetime.date):
    queries = create_queries()
    query_spec_lists = create_query_specs.map(
        query=queries,
        start_date=start_date,
        end_date=end_date,
    )
    query_specs = flatten_specs(query_spec_lists)
    posts = run_query.map(query_specs=query_specs)
    write_post.map(posts)  # batched(posts, 100))


def main():
    start_date = datetime.date.today() - datetime.timedelta(days=3)
    end_date = datetime.date.today()
    pipeline(start_date, end_date)


if __name__ == "__main__":
    main()
