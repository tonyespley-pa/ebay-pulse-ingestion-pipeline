import time
from typing import Optional, Any, TypeVar, List, Dict
from collections.abc import Callable

from bcr_api.bwproject import BWProject, BWUser
from bcr_api.bwresources import BWQueries
from loguru import logger

from models import QueryExecutionSpecification, Post, TimeWindow, QueryDefinition
from services.transform import brandwatch_mention_to_post_fields
from settings import settings


_P = TypeVar("_P")
_T = TypeVar("_T")


# Monkey patching the `validate_query_search` method of some classes
# This to prevent another API call - but also because of a bug in version 1.5.1
# where the keyword `language` is added to the API call (instead of `languages`)
def disabled_validate_query_search(self, **kwargs):
    return

BWQueries.validate_query_search = disabled_validate_query_search
BWUser.validate_query_search = disabled_validate_query_search


_NR_RETRIES = 5
_WAIT_SECONDS = 660


def _execute_with_retry(
        func: Callable[[_P], _T],
        *args: Any,
        **kwargs: Any,
) -> _T:
    """
    This function takes a callable and args and kwargs, calls the function with these
    parameters. When that call throws an exception, this function waits a predefined
    number of seconds (_WAIT_SECONDS) before retrying. It tries a maximum of _NR_RETRIES.

    The result of calling the callable is returned - or if the maximum number of retries
    is reached, a TimeoutError is raised.
    """
    retry_count = _NR_RETRIES
    while retry_count > 0:
        try:
            result = func(*args, **kwargs)
        except Exception as e:
            logger.warning(
                "Failed to execute function '{func_name}', "
                "with exception {exception}; retying",
                func_name=func.__name__,
                exception=str(e),
            )
            time.sleep(_WAIT_SECONDS)
            retry_count -= 1
        else:
            logger.debug(
                "Function {func_name} succeeded",
                func_name=func.__name__,
            )
            return result
    logger.error(
        "Brandwatch API call '{func_name}' failed.",
        func_name=func.__name__,
    )
    raise TimeoutError(
        f"Brandwatch API call function '{func.__name__}' failed."
    )


def _create_query_name(query_definition: QueryDefinition) -> str:
    return f"{settings.BRANDWATCH_QUERY_NAME}-{query_definition.marketplace}"


def _get_brandwatch_project(project: Optional[BWProject]) -> BWProject:
    return project or _execute_with_retry(
        BWProject,
        token=settings.BRANDWATCH_TOKEN,
        project=settings.BRANDWATCH_PROJECT,
    )


def _get_brandwatch_queries(project: Optional[BWProject]) -> BWQueries:
    project = _get_brandwatch_project(project)
    return _execute_with_retry(BWQueries, project)


def clear_brandwatch_query(
        query_definition: QueryDefinition,
        project: Optional[BWProject] = None,
) -> None:
    queries = _get_brandwatch_queries(project)
    query_name = _create_query_name(query_definition)
    if query_name not in queries.names:
        raise KeyError(f"Brandwatch query '{query_name}' not found")
    return queries.delete(query_name)


def clear_brandwatch_queries(project: Optional[BWProject] = None) -> None:
    logger.info("Clearing brandwatch queries...")
    queries = _get_brandwatch_queries(project)
    for query_name in queries.names:
        logger.debug("Removing query {query_name}", query_name=query_name)
        _execute_with_retry(queries.delete, query_name)


def create_brandwatch_query(
        query_definition: QueryDefinition,
        project: Optional[BWProject] = None
):
    logger.info("Creating brandwatch query...")
    project: BWProject = project or _execute_with_retry(
        BWProject,
        token=settings.BRANDWATCH_TOKEN,
        project=settings.BRANDWATCH_PROJECT,
    )
    queries: BWQueries = _execute_with_retry(BWQueries, project)
    query_name = _create_query_name(query_definition)
    logger.info(
        "Uploading query for marketplace '{marketplace}' "
        "to query '{query_name}', "
        "in Brandwatch project {project_id}",
        marketplace=query_definition.marketplace,
        query_name=query_name,
        project_id=settings.BRANDWATCH_PROJECT,
    )
    _execute_with_retry(
        queries.upload,
        name=query_name,
        booleanQuery=query_definition.query,
        languages=query_definition.languages,
        samplePercentage=query_definition.sample_percentage,
        startDate=query_definition.start_date.isoformat(),
    )
    return queries.get_resource_id(query_name)


def extract_posts(
        query_definition: QueryDefinition,
        time_window: TimeWindow,
        project: Optional[BWProject] = None,
) -> List[Post]:
    logger.info(
        "Extracting mentions for marketplace '{marketplace}' "
        "for time window [{start_date}, {end_date}]",
        marketplace=query_definition.marketplace,
        start_date=time_window.start_date.isoformat(),
        end_date=time_window.end_date.isoformat(),
    )
    query_name = _create_query_name(query_definition)
    queries = _get_brandwatch_queries(project)
    if query_name not in queries.names:
        raise KeyError(f"Brandwatch query '{query_name}' not found")

    mentions = _execute_with_retry(
        queries.get_mentions,
        name=query_name,
        startDate=time_window.start_date.isoformat(),
        endDate=time_window.end_date.isoformat(),
    )
    return [
        Post.model_validate(
            {
                "marketplace": query_definition.marketplace,
                **brandwatch_mention_to_post_fields(mention),
            }
        )
        for mention in mentions
    ]
