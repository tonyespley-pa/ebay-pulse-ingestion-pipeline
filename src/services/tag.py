import time
from typing import List, Optional, Dict

import requests
from loguru import logger
from pydantic import TypeAdapter

from models import Post, PostWithTags
from settings import settings


class _Processor:

    def __init__(self, posts: List[Post], tagging_host: str):
        self._posts = posts
        self._tagging_host = tagging_host
        self._base_url = tagging_host + "/v1/ai/classification-agent"
        self._session_id: Optional[str] = None
        self._ai_response: Optional[Dict] = None
        self._poll_count: int = 0

    def initiate_tagging(self):
        type_adapter = TypeAdapter(List[Post])
        posts_json = type_adapter.dump_json(self._posts)

        response = requests.get(f"{self._base_url}/start_session")
        response.raise_for_status()
        self._session_id = response.json()["session_id"]

        payload = {
            "session_id": self._session_id,
            "event": "input_event",
            "event_input": posts_json,
        }
        response = requests.post(f"{self._base_url}/event", json=payload)
        response.raise_for_status()

        ai_response = response.json()
        if ai_response.get("error", ""):
            logger.error(
                "Tagging server {tagging_host} returned an error during init: '{error}'",
                tagging_host=self._tagging_host,
                error=ai_response["error"],
            )
        self._ai_response = ai_response

    def _poll(self):
        event = {
            "session_id": self._session_id,
            "event": "poll",
        }
        response = requests.get(f"{self._base_url}/event", json=event)
        response.raise_for_status()
        return response.json()

    def _process_error(self):
        logger.error(
            "Tagging server {tagging_host} returned an error '{error}'",
            tagging_host=self._tagging_host,
            error=self._ai_response["error"],
        )
        raise ValueError(self._ai_response["error"])

    def _process_poll(self):
        if self._poll_count > settings.TAGGING_MAX_POLLS:
            logger.error(
                "Tagging server {tagging_host} reached max poll count",
                tagging_host=self._tagging_host,
            )
            raise TimeoutError("Max number of polls reached")
        logger.debug("Tagging server {tagging_host} needs a poll")
        time.sleep(settings.TAGGING_POLL_INTERVAL)
        self._poll_count += 1
        self._ai_response = self._poll()

    def wait_for_result(self) -> str:
        while self._ai_response.get("next_actions", None):
            if self._ai_response.get("error", None):
                self._process_error()
            if "poll" in self._ai_response.get("next_actions", []):
                self._process_poll()

        if self._ai_response.get("error", None):
            self._process_error()
        if "##ERROR##" in self._ai_response.get("response", ""):
            logger.error(
                "Tagging server {tagging_host} reported an error: '{error}'",
                tagging_host=self._tagging_host,
                error=self._ai_response["response"],
            )
            raise ValueError(self._ai_response["response"])
        return self._ai_response["response"]


def tag_posts(posts: List[Post], tagging_host: str) -> List[PostWithTags]:
    if len(posts) == 0:
        return []

    processor = _Processor(posts, tagging_host)
    processor.initiate_tagging()
    tagging_result = processor.wait_for_result()

