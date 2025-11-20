import atexit
from typing import Optional
import multiprocessing as mp

import requests
from requests.adapters import HTTPAdapter
from urllib3 import Retry

from settings import settings


_HTTP_SESSION: Optional[requests.Session] = None
_LOCK = mp.Lock()


def get_session() -> requests.Session:
    global _HTTP_SESSION
    with _LOCK:
        if _HTTP_SESSION is None:
            _HTTP_SESSION = requests.Session()
            _HTTP_SESSION.headers.update({"Accept-Encoding": "gzip, deflate"})

            retry_strategy = Retry(
                total=settings.HTTP_MAX_RETRIES,
                backoff_factor=2,
                status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=[
                    "HEAD",
                    "GET",
                    "PUT",
                    "DELETE",
                    "OPTIONS",
                    "TRACE",
                    "POST",
                ],
                raise_on_status=False,
            )
            adapter = HTTPAdapter(
                pool_connections=settings.HTTP_POOL_CONNECTIONS,
                pool_maxsize=settings.HTTP_POOL_MAX_SIZE,
                max_retries=retry_strategy,
            )
            _HTTP_SESSION.mount("http://", adapter)
            _HTTP_SESSION.mount("https://", adapter)

            atexit.register(lambda: _HTTP_SESSION.close())

    return _HTTP_SESSION
