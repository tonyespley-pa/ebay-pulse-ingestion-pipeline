import time
from typing import Optional, Any, TypeVar, List
from collections.abc import Callable

from bcr_api.bwproject import BWProject
from bcr_api.bwresources import BWGroups, BWQueries
from loguru import logger

from models import QueryExecutionSpecification, Post
from settings import settings


_P = TypeVar("_P")
_T = TypeVar("_T")


class BWExtractor:

    def __init__(
            self,
            query_exec_specs: QueryExecutionSpecification,
            project: Optional[BWProject] = None,
            nr_retries: int = 5,
            wait_seconds: int = 660,
    ):
        self.project: BWProject = project or BWProject(
            token=settings.BRANDWATCH_TOKEN,
            project=settings.BRANDWATCH_PROJECT,
        )
        self.queries = BWQueries(self.project)

        self.query_exec_specs = query_exec_specs
        self.nr_retries = nr_retries
        self.wait_seconds = wait_seconds

        self._upload_query()

    def _execute_with_retry(
            self,
            func: Callable[[_P], _T],
            *args: Any,
            **kwargs: Any,
    ) -> _T:
        retry_count = self.nr_retries
        while retry_count > 0:
            try:
                result = func(*args, **kwargs)
            except Exception as e:
                logger.warning("Failed to execute function, retying")
                time.sleep(self.wait_seconds)
                retry_count -= 1
            else:
                logger.debug(
                    "Query {query_name} uploaded",
                    query_name=self.query_exec_specs.query.name,
                )
                return result
        logger.error(
            "Uploading query '{query_name}' failed",
            query_name=self.query_exec_specs.query.name,
        )
        raise TimeoutError(
            f"Upload of query '{self.query_exec_specs.query.name}' failed."
        )

    def _upload_query(self):
        self._execute_with_retry(
            self.queries.upload,
            name=self.query_exec_specs.query.name,
            booleanQuery=self.query_exec_specs.query.query,
        )

    def extract_posts(self) -> List[Post]:
        mentions = self._execute_with_retry(
            self.queries.get_mentions,
            name=self.query_exec_specs.query.name,
            startDate=self.query_exec_specs.start_date.isoformat(),
            endDate=self.query_exec_specs.end_date.isoformat(),
        )
        return [
            Post(
                source=mention.get("contentSourceName"),
                country_code=mention.get("countryCode"),
                marketplace=self.query_exec_specs.query.name,
                content=mention.get("fullText"),
                url=mention.get("url"),
                author=mention.get("author"),
                reach=mention.get("reachEstimate"),
                publication_timestamp=mention.get("date"),
                raw_properties=mention,
            )
            for mention in mentions
        ]
