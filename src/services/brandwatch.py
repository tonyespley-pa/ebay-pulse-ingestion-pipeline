import datetime
import time
from http import HTTPStatus
from typing import Optional, Any, TypeVar, List, Dict, Tuple, Generator
from collections.abc import Callable

import requests
from loguru import logger
from requests import HTTPError

from models import Post, TimeWindow, QueryDefinition
from services.http_session import get_session
from services.transform import brandwatch_mention_to_post_fields, is_valid_mention
from settings import settings


_P = TypeVar("_P")
_T = TypeVar("_T")


_BW_API = "https://api.brandwatch.com/"


def _execute_with_retry(
    func: Callable[[_P], _T],
    *args: Any,
    **kwargs: Any,
) -> _T:
    """
    This function takes a callable and args and kwargs, calls the function with
    these parameters. When that call throws an exception, this function waits
    a predefined number of seconds (_WAIT_SECONDS) before retrying. It tries a
    maximum of _NR_RETRIES.

    The result of calling the callable is returned - or if the maximum number
    of retries is reached, a TimeoutError is raised.
    """
    retry_count = settings.BRANDWATCH_NR_RETRIES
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
            time.sleep(settings.BRANDWATCH_WAIT_SECONDS)
            retry_count -= 1
        else:
            logger.debug(
                "Function {func_name} succeeded",
                func_name=func.__name__,
            )
            return result
    logger.error(
        "BW API call '{func_name}' failed.",
        func_name=func.__name__,
    )
    raise TimeoutError(f"BW API call function '{func.__name__}' failed.")

def _request_with_retry(
    method: str,
    url: str,
    params: Optional[Dict]=None,
    json: Optional[Dict]=None,
    headers: Optional[Dict]=None,
) -> Dict:
    retry_count = settings.BRANDWATCH_NR_RETRIES
    while retry_count > 0:
        try:
            response = get_session().request(
                method=method,
                url=_BW_API + url,
                headers=headers,
                params=params,
                json=json,
            )
            response.raise_for_status()
        except HTTPError as e:
            if e.response.status_code != HTTPStatus.TOO_MANY_REQUESTS:
                raise e

            logger.warning(
                "Too many Brandwatch requests; retrying url {url}",
                url=url,
            )
            time.sleep(settings.BRANDWATCH_WAIT_SECONDS)
            retry_count -= 1
        else:
            logger.debug("Brandwatch request to {url} succeeded", url=url)
            return response.json()

    logger.error("Brandwatch request to {url} failed.", url=url)
    raise TimeoutError("Brandwatch request to failed.")


def _authenticate(username: str, password: str) -> Dict:
    return _request_with_retry(
        method="POST",
        url="oauth/token",
        params={"username": username, "password": password},
    )


class BrandwatchRetriever:

    def __init__(
            self,
            username: str,
            password: str,
            project_name: str,
            query_name_base: str,
            query_definition: QueryDefinition,
            start_date: datetime.datetime,
            end_date: datetime.datetime,
    ):
        self.start_date = start_date
        self.end_date = end_date
        self.auth = _authenticate(username, password)
        self.project_id = self._get_project_id(project_name)
        self.query_definition = query_definition
        self.query_name = f"{query_name_base} {query_definition.marketplace}"
        self.query_id = self._create_query()
        self.query_complete: bool = False

    @property
    def _auth_header(self) -> Dict:
        return {"Authorization": f"Bearer {self.auth['access_token']}"}

    def _request_brandwatch_with_retry(
            self,
            method: str,
            url: str,
            params: Optional[Dict]=None,
            json: Optional[Dict]=None,
    ) -> Dict:
        return _request_with_retry(
            method=method,
            url=url,
            params=params,
            json=json,
            headers=self._auth_header,
        )

    def _get_project_id(self, project_name: str) -> int:
        projects = self._request_brandwatch_with_retry(
            method="GET",
            url="projects/summary",
        )
        for project in projects["results"]:
            if project["name"] == project_name:
                return project["id"]

        logger.error(
            "Failed to find project {project_name}",
            project_name=project_name,
        )
        raise ValueError("Could not find project")

    def _create_query(self) -> int:
        query = {
            "name": self.query_name,
            "booleanQuery": self.query_definition.query,
            "startDate": self.query_definition.start_date,
            "languages": self.query_definition.languages,
        }
        query_details = self._request_brandwatch_with_retry(
            method="POST",
            url=f"projects/{self.project_id}/queries",
            json=query,
        )
        return query_details["id"]

    def _get_query_percent_complete(self) -> int:
        queries_details = self._request_brandwatch_with_retry(
            method="GET",
            url=f"projects/{self.project_id}/queries",
        )
        for query_details in queries_details["results"]:
            if query_details["id"] == self.query_id:
                return query_details["percentComplete"]

        logger.error(
            "Failed to find query {query_id} with name {query_name}",
            query_id=self.query_id,
            query_name=self.query_name,
        )
        raise ValueError("Could not find query")

    def wait_for_query_completion(self) -> bool:
        while not self.query_complete:
            time.sleep(30)
            percent_complete = self._get_query_percent_complete()
            self.query_complete = percent_complete == 100
        return self.query_complete

    def delete_query(self):
        self._request_brandwatch_with_retry(
            method="DELETE",
            url=f"projects/{self.project_id}/queries/{self.query_id}"
        )

    def mentions(self) -> Generator[Dict[str, Any], None, None]:
        self.wait_for_query_completion()
        for time_window in self.query_definition.create_time_windows(
                self.start_date,
                self.end_date,
        ):
            mentions_params = {
                "queryId": self.query_id,
                "startDate": time_window.start_date.isoformat(),
                "endDate": time_window.end_date.isoformat(),
                "pageSize": 5000,
                "orderBy": "date",
                "orderDirection": "asc",
            }
            cursor: Optional[str] = "first"
            while cursor is not None:
                if cursor != "first":
                    mentions_params["cursor"] = cursor
                mentions_result = self._request_brandwatch_with_retry(
                    method="GET",
                    url=f"projects/{self.project_id}/data/mentions/fulltext",
                    params=mentions_params,
                )
                for mention in mentions_result["results"]:
                    yield mention
                cursor = mentions_result.get("nextCursor", None)

    def posts(self) -> Generator[Post, None, None]:
        for mention in self.mentions():
            if not is_valid_mention(mention):
                continue
            post_fields = brandwatch_mention_to_post_fields(
                mention, self.query_definition.marketplace
            ),
            yield Post.model_validate(post_fields)
