import datetime
import time
from http import HTTPStatus
from typing import Optional, List, Dict, Tuple

from loguru import logger
from pydantic import ValidationError
from requests import HTTPError

from models import Post, QueryDefinition
from services.http_session import get_session
from services.transform import brandwatch_mention_to_post_fields, is_valid_mention
from settings import settings


_BW_API = "https://api.brandwatch.com/"


def _request_with_retry(
    method: str,
    url: str,
    params: Optional[Dict] = None,
    json: Optional[Dict] = None,
    headers: Optional[Dict] = None,
) -> Dict:
    logger.debug(
        "making a {method} request to {url} with params {params}, "
        "json {json}, and {nr_headers} headers",
        method=method.upper(),
        url=url,
        params=params,
        json=json,
        nr_headers=len(headers) if headers else "no",
    )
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


def _authenticate(username: str, password: str, token: str) -> Dict:
    if token:
        return {
            "access_token": token,
            "token_type": "bearer",
        }
    return _request_with_retry(
        method="POST",
        url="oauth/token",
        params={"username": username, "password": password},
    )


class BrandwatchProjectManager:
    def __init__(
        self,
        username: str,
        password: str,
        token: str,
        project_name: str,
    ):
        self.auth = _authenticate(username, password, token)
        self.project_id = self._get_project_id(project_name)

    @property
    def _auth_header(self) -> Dict:
        return {"Authorization": f"Bearer {self.auth['access_token']}"}

    def _request_brandwatch_with_retry(
        self,
        method: str,
        url: str,
        params: Optional[Dict] = None,
        json: Optional[Dict] = None,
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

    def get_all_queries(self):
        return self._request_brandwatch_with_retry(
            method="GET",
            url=f"projects/{self.project_id}/queries",
        )

    def clear_all_queries(self):
        logger.info("Clearing all queries from the Brandwatch project")
        queries_details = self.get_all_queries()
        for query_details in queries_details["results"]:
            self._request_brandwatch_with_retry(
                method="DELETE",
                url=f"projects/{self.project_id}/queries/{query_details['id']}",
            )


class BrandwatchRetriever(BrandwatchProjectManager):

    def __init__(
        self,
        username: str,
        password: str,
        token: str,
        project_name: str,
        query_name_base: str,
        batch_size: int,
        query_definition: QueryDefinition,
        start_date: datetime.datetime,
        end_date: datetime.datetime,
    ):
        super().__init__(username, password, token, project_name)

        self.start_date = start_date
        self.end_date = end_date
        self.query_definition = query_definition
        self.query_name = (
            f"{query_name_base} {query_definition.unique_query_name} "
            f"{datetime.datetime.now(tz=datetime.timezone.utc).isoformat()}"
        )
        self.batch_size = batch_size
        self.batch_number = 0

        self.query_id = self._create_query()
        self.query_complete: bool = False
        self.sample_rate: Optional[int] = None
        self.next_cursor: Optional[str] = "__first__"

    def _create_query(self) -> int:
        query = {
            "name": self.query_name,
            "booleanQuery": self.query_definition.query,
            "startDate": self.query_definition.start_date.isoformat(),
            "languages": self.query_definition.languages,
            "contentSources": self.query_definition.content_sources,
        }
        query_details = self._request_brandwatch_with_retry(
            method="POST",
            url=f"projects/{self.project_id}/queries",
            json=query,
        )
        return query_details["id"]

    def _get_query_details(self) -> Dict:
        queries_details = self.get_all_queries()
        for query_details in queries_details["results"]:
            if query_details["id"] == self.query_id:
                return query_details

        logger.error(
            "Failed to find query {query_id} with name {query_name}",
            query_id=self.query_id,
            query_name=self.query_name,
        )
        raise ValueError("Could not find query")

    def wait_for_query_completion(self) -> bool:
        while not self.query_complete:
            query_details = self._get_query_details()

            percent_complete = query_details["percentComplete"]
            self.query_complete = percent_complete == 100
            self.sample_rate = query_details.get("samplePercentage", None)

            if not self.query_complete:
                logger.info(
                    "Query {query_name} ({query_id}) not yet completed, "
                    "at {percent_complete}%",
                    query_name=self.query_name,
                    query_id=query_details["id"],
                    percent_complete=percent_complete,
                )
                time.sleep(30)
            elif self.sample_rate and self.sample_rate < 100:
                logger.warning(
                    "Sample Percentage for marketplace '{marketplace}' "
                    "is less than 100%, at {pct}%",
                    marketplace=self.query_definition.marketplace,
                    pct=query_details["samplePercentage"],
                )

        return self.query_complete

    def delete_query(self):
        self._request_brandwatch_with_retry(
            method="DELETE", url=f"projects/{self.project_id}/queries/{self.query_id}"
        )

    def get_next_batch(self) -> Tuple[int, List[Post]]:
        """
        Returns the next batch number and batch of posts.
        Raises StopIteration if there are no more batches.
        """
        if not self.next_cursor:
            raise StopIteration()

        self.wait_for_query_completion()

        mentions_params = {
            "queryId": self.query_id,
            "startDate": self.start_date.isoformat(),
            "endDate": self.end_date.isoformat(),
            "pageSize": self.batch_size,
            "orderBy": "date",
            "orderDirection": "asc",
        }
        if self.next_cursor != "__first__":
            mentions_params["cursor"] = self.next_cursor

        mentions_result = self._request_brandwatch_with_retry(
            method="GET",
            url=f"projects/{self.project_id}/data/mentions/fulltext",
            params=mentions_params,
        )
        self.next_cursor = mentions_result.get("nextCursor", None)

        posts_fields = [
            brandwatch_mention_to_post_fields(
                mention, self.query_definition.marketplace
            )
            for mention in mentions_result["results"]
            if is_valid_mention(mention)
        ]

        posts = []
        for post_fields in posts_fields:
            try:
                posts.append(Post.model_validate(post_fields))
            except ValidationError as e:
                logger.error(
                    "Failed to validate post fields from Brandwatch mention: "
                    "{post_fields}. Error: {error}",
                    post_fields=post_fields,
                    error=e,
                )
        batch_number = self.batch_number
        self.batch_number += 1

        return batch_number, posts
