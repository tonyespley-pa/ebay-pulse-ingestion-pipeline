import http
from typing import Any, Dict

import backoff
import requests
from loguru import logger

from services.http_session import get_session
from settings import settings


@backoff.on_exception(
    backoff.expo,
    requests.exceptions.RequestException,
    max_time=30 * 60,
    giveup=lambda e: getattr(e.response, "status_code", 500) != http.HTTPStatus.TOO_MANY_REQUESTS,
)
def call_vast_endpoint(
        method: str,
        endpoint: str,
        data: Dict = None,
        with_auth: bool = False,
):
    logger.trace(
        "Calling {method} on vast endpoint {endpoint} with data '{data}'",
        method=method,
        endpoint=endpoint,
        data=data,
    )
    headers = (
        {"Authorization": f"Bearer {settings.VASTAI_API_TOKEN}"}
        if with_auth
        else None
    )
    response = get_session().request(
        method=method,
        url="https://console.vast.ai/api/v0/" + endpoint,
        json=data,
        headers=headers,
        timeout=(10, 60),
    )
    response.raise_for_status()
    logger.trace("VAST API response: '{text}'", text=response.text)
    return response.json()
