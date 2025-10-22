import time
from typing import Optional, Any, TypeVar, List, Dict
from collections.abc import Callable

from bcr_api.bwproject import BWProject, BWUser
from bcr_api.bwresources import BWQueries
from loguru import logger

from models import QueryExecutionSpecification, Post, TimeWindow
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


def clear_brandwatch_queries(project: Optional[BWProject] = None) -> None:
    logger.info("Clearing brandwatch queries...")
    project: BWProject = project or _execute_with_retry(
        BWProject,
        token=settings.BRANDWATCH_TOKEN,
        project=settings.BRANDWATCH_PROJECT,
    )
    queries: BWQueries = _execute_with_retry(BWQueries, project)
    for query_name in queries.names:
        logger.debug("Removing query {query_name}", query_name=query_name)
        _execute_with_retry(queries.delete, query_name)


class BWExtractor:

    def __init__(
            self,
            query_spec: QueryExecutionSpecification,
            project: Optional[BWProject] = None,
            nr_retries: int = 5,
            wait_seconds: int = 660,
    ):
        """
        A Brandwatch Extractor can extract Posts from Brandwatch. Defined by a
        QueryExecutionSpecification.

        **NOTE:** One can only ever have one Brandwatch extractor running at the same time
        for the same contract.
        """
        self.project: BWProject = project or _execute_with_retry(
            BWProject,
            token=settings.BRANDWATCH_TOKEN,
            project=settings.BRANDWATCH_PROJECT,
        )
        self.queries = _execute_with_retry(
            BWQueries,
            self.project,
        )

        self.query_spec = query_spec
        self.nr_retries = nr_retries
        self.wait_seconds = wait_seconds

        self.clean_up()
        self._upload_query()

    @property
    def query_name(self) -> str:
        return f"{settings.BRANDWATCH_QUERY_NAME}-{self.query_spec.query.marketplace}"

    def _query_exists(self) -> bool:
        logger.debug(
            "Checking if query '{query_name}' already exists "
            "for marketplace {marketplace}, "
            "in Brandwatch project {project_id}",
            query_name=self.query_name,
            marketplace=self.query_spec.query.marketplace,
            project_id=settings.BRANDWATCH_PROJECT,
        )
        try:
            resource_id = self.queries.get_resource_id(self.query_name)
            return self.queries.check_resource_exists(resource_id)
        except KeyError:
            return False

    def _remove_query(self):
        logger.debug(
            "Removing query '{query_name}' from Brandwatch project {project_id}",
            query_name=self.query_name,
            project_id=settings.BRANDWATCH_PROJECT,
        )
        _execute_with_retry(
            self.queries.delete,
            self.query_name,
        )

    def _upload_query(self):
        logger.info(
            "Uploading query for marketplace '{marketplace}' "
            "to query '{query_name}', "
            "in Brandwatch project {project_id}",
            marketplace=self.query_spec.query.marketplace,
            query_name=self.query_name,
            project_id=settings.BRANDWATCH_PROJECT,
        )
        _execute_with_retry(
            self.queries.upload,
            name=self.query_name,
            booleanQuery=self.query_spec.query.query,
            languages=self.query_spec.query.languages,
            samplePercentage=self.query_spec.query.sample_percentage,
            startDate=self.query_spec.query.start_date.isoformat(),
        )

    def _extract_mentions(
            self,
            time_window: TimeWindow,
    ) -> List[Dict[str, Any]]:
        logger.debug(
            "Extracting mentions for marketplace '{marketplace}' on the Brandwatch project",
            marketplace=self.query_spec.query.marketplace,
        )
        return _execute_with_retry(
            self.queries.get_mentions,
            name=self.query_name,
            startDate=time_window.start_date.isoformat(),
            endDate=time_window.end_date.isoformat(),
        )

    def extract_posts(self) -> List[Post]:
        return [
            Post.model_validate(
                {
                    "marketplace": self.query_spec.query.marketplace,
                    **brandwatch_mention_to_post_fields(mention),
                }
            )
            for time_window in self.query_spec.windows
            for mention in self._extract_mentions(time_window)
        ]

    def clean_up(self):
        if self._query_exists():
            logger.info(
                "Removing query '{query_name}' from Brandwatch project {project_id}",
                query_name=self.query_spec.query.marketplace,
                project_id=settings.BRANDWATCH_PROJECT,
            )
            self._remove_query()
