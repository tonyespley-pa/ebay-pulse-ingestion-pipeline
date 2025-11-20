import time
from typing import List, Optional, Dict

from genie_flow_invoker.doc_proc import ChunkedDocument
from loguru import logger
from pydantic import TypeAdapter

from models import Post
from services.http_session import get_session


class TaggingProcessor:

    def __init__(self, tagging_host: str, max_polls: int, poll_interval: int):
        self._tagging_host = tagging_host
        self._session_id: str = self._start_session()
        self._ai_response: Optional[Dict] = None
        self._poll_count: int = max_polls
        self._poll_interval: int = poll_interval

    @property
    def session_id(self) -> str:
        return self._session_id

    def _start_session(self) -> str:
        response = get_session().get(
            url=f"{self._tagging_host}/start_session",
            timeout=(10, 60),
        )
        response.raise_for_status()
        session_id = response.json()["session_id"]
        logger.info(
            "Tagging started with session id {session_id}",
            session_id=session_id,
        )
        return session_id

    def initiate_tagging(self, posts: List[Post]):
        type_adapter = TypeAdapter(List[Post])
        posts_json = type_adapter.dump_json(posts).decode("utf-8")

        payload = {
            "session_id": self._session_id,
            "event": "input_event",
            "event_input": posts_json,
        }
        response = get_session().post(
            url=f"{self._tagging_host}/event",
            json=payload,
            timeout=(10, 60),
        )
        response.raise_for_status()

        ai_response = response.json()
        if ai_response.get("error", ""):
            logger.error(
                "Tagging server {tagging_host} returned an "
                "error during init: '{error}'",
                tagging_host=self._tagging_host,
                error=ai_response["error"],
            )
            raise ValueError("Failed to initialize tagging")

        self._ai_response = ai_response

    def _poll(self):
        event = {
            "session_id": self._session_id,
            "event": "poll",
            "event_input": "",
        }
        response = get_session().post(
            url=f"{self._tagging_host}/event",
            json=event,
            timeout=(10, 60),
        )
        response.raise_for_status()
        return response.json()

    def _process_error(self):
        logger.error(
            "Tagging server {tagging_host}, session {session_id} returned an error '{error}'",
            tagging_host=self._tagging_host,
            session_id=self._session_id,
            error=self._ai_response["error"],
        )
        raise ValueError(self._ai_response["error"])

    def _process_poll(self):
        if self._poll_count <= 0:
            logger.error(
                "Tagging server {tagging_host}, session {session_id} reached max poll count",
                tagging_host=self._tagging_host,
                session_id=self._session_id,
            )
            raise TimeoutError("Max number of polls reached")
        logger.debug(
            "Tagging server {tagging_host} needs a poll for session {session_id}",
            tagging_host=self._tagging_host,
            session_id=self._session_id,
        )
        time.sleep(self._poll_interval)
        self._poll_count -= 1
        self._ai_response = self._poll()

    def _process_advance(self):
        logger.info(
            "Tagging server {tagging_host} received advance with message '{message}'",
            tagging_host=self._tagging_host,
            message=self._ai_response["response"],
        )
        event = {
            "session_id": self._session_id,
            "event": "advance",
        }
        logger.debug("Tagging server {tagging_host} needs an advance")
        response = get_session().post(
            url=f"{self._tagging_host}/event",
            json=event,
            timeout=(10, 60),
        )
        response.raise_for_status()
        self._ai_response = response.json()

    def wait_for_result(self) -> str:
        while self._ai_response.get("next_actions", None):
            if self._ai_response.get("error", None):
                self._process_error()
            elif "poll" in self._ai_response.get("next_actions", []):
                self._process_poll()
            elif "advance" in self._ai_response.get("next_actions", []):
                self._process_advance()
            else:
                logger.error(
                    "Tagging server {tagging_host} returned "
                    "unexpected next actions: {next_actions}",
                    tagging_host=self._tagging_host,
                    next_actions=self._ai_response["next_actions"],
                )
                raise ValueError("Unexpected next actions")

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

    def parse_results(self) -> List[ChunkedDocument]:
        type_adapter = TypeAdapter(List[ChunkedDocument])
        chunked_documents = type_adapter.validate_json(self._ai_response["response"])
        return chunked_documents
