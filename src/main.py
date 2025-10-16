import datetime
from collections import defaultdict, namedtuple
from itertools import chain  #, batched
from typing import List, Dict, Any, TypeVar, DefaultDict, Tuple

from loguru import logger
from prefect import flow, task

from models import QueryDefinition, QueryExecutionSpecification, Post
from services.brandwatch import BWExtractor


BatchedPosts = namedtuple("BatchedPosts", ["index", "posts"])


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
def flatten_specs(
        specs_lists: List[List[QueryExecutionSpecification]]
) -> List[QueryExecutionSpecification]:
    return list(chain(*specs_lists))


@task
def create_batches(posts_per_query: List[List[Post]], batch_size: int = 1000) -> List[BatchedPosts]:
    """
    Creates batches from lists of posts (one list per query spec).
    Returns a flat list of BatchedPosts, each containing the starting index
    within its source list and the corresponding slice of posts.
    Max batch size defaults to 1000.
    """
    logger.debug(
        "Creating batches of (max) batch size '{batch_size}'",
        batch_size=batch_size,
    )
    batches: List[BatchedPosts] = []
    for posts in posts_per_query:
        for i in range(0, len(posts), batch_size):
            batches.append(BatchedPosts(i, posts[i:(i + batch_size)]))
    return batches


@task
def run_queries(query_specs: List[QueryExecutionSpecification]) -> List[List[Post]]:
    result: List[List[Post]] = list()
    for query_spec in query_specs:
        bw_manager = BWExtractor(query_spec)
        result.append(bw_manager.extract_posts())
    logger.debug(
        "Retrieved {nr_posts} posts from {nr_queries} queries",
        nr_posts=sum(len(ps) for ps in result),
        nr_queries=len(query_specs),
    )
    return result


@task
def write_post(batched_posts: BatchedPosts):
    print(batched_posts)
    return

    if len(batched_posts.posts) == 0:
        return

    first_post = batched_posts.posts[0]
    filename = (
        f"posts-{first_post.query_exec.query.query}-"
        f"{first_post.query_exec.start_date.isoformat()}-"
        f"{first_post.query_exec.end_date.isoformat()}-"
        f"{batched_posts.index:04}.jsonl"
    )
    with open(filename, "w") as f:
        for post in batched_posts.posts:
            f.write(post.model_dump_json(exclude={"query_exec"}))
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
    posts_per_query_spec = run_queries(query_specs)
    post_batches = create_batches(posts_per_query_spec)
    write_post.map(post_batches)  # map over flat list of BatchedPosts


def main():
    start_date = datetime.date.today() - datetime.timedelta(days=2)
    end_date = datetime.date.today()
    pipeline(start_date, end_date)


if __name__ == "__main__":
    main()
