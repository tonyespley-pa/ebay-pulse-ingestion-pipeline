import atexit
from typing import Optional

import requests
from requests.adapters import HTTPAdapter

from settings import settings


_HTTP_SESSION: Optional[requests.Session] = None


def get_session() -> requests.Session:
    global _HTTP_SESSION
    if _HTTP_SESSION is None:
        _HTTP_SESSION = requests.Session()
        adapter = HTTPAdapter(
            pool_connections=settings.HTTP_POOL_CONNECTIONS,
            pool_maxsize=settings.HTTP_POOL_MAX_SIZE,
            max_retries=settings.HTTP_MAX_RETRIES,
        )
        _HTTP_SESSION.mount('http://', adapter)
        _HTTP_SESSION.mount('https://', adapter)

        atexit.register(lambda: _HTTP_SESSION.close())

    return _HTTP_SESSION
