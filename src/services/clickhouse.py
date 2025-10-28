from typing import List, Optional, Tuple

import multiprocessing as mp
import clickhouse_connect
from clickhouse_connect.driver.client import Client
from genie_flow_invoker.doc_proc import ChunkedDocument

from settings import settings

# singleton pattern with semaphore
_CLICKHOUSE_CLIENT: Optional[Client] = None

_LOCK = mp.Lock()

_CLICKHOUSE_COLUMNS = (
    "post_id",
    "source",
    "country_code",
    "marketplace",
    "domain",  # TODO: cant remember if this is going into clickouse or not
    "product_category",
    "sentiment_overall",
    "sentiment_trust",
    "sentiment_usability",
    "sentiment_transparency",
    "sentiment_value",
    "sentiment_connection",
    "author_role",
    "mentions_share",
    "reach_share",
    "publication_timestamp",
)


def map_to_tuple(d: dict, clickhouse_columns: Tuple) -> Tuple:
    return tuple(d.get(key, "") for key in clickhouse_columns)


def transform_to_dataframe(chunked_documents: List[ChunkedDocument]) -> List[Tuple]:
    # Transform ChunkedDocument objects into a list of tuples
    result = []
    for doc in chunked_documents:
        document_metadata = doc.document_metadata or {}
        for chunk in doc.chunks:
            flattened_dict = document_metadata.copy()
            flattened_dict.update(
                chunk.custom_properties if chunk.custom_properties else {}
            )
            result.append(map_to_tuple(flattened_dict, _CLICKHOUSE_COLUMNS))
    return result


def get_clickhouse_client() -> Client:
    global _CLICKHOUSE_CLIENT
    with _LOCK:
        if _CLICKHOUSE_CLIENT is None:
            _CLICKHOUSE_CLIENT = clickhouse_connect.get_client(
                # get from pydantic settings
                host=settings.CLICKHOUSE_HOST,
                port=settings.CLICKHOUSE_PORT,
                password=settings.CLICKHOUSE_PASSWORD,
                username=settings.CLICKHOUSE_USERNAME,
                database=settings.CLICKHOUSE_DATABASE,
                autogenerate_session_id=False,
            )

    return _CLICKHOUSE_CLIENT


def persist_into_clickhouse(data: List[Tuple]):
    client = get_clickhouse_client()
    client.insert(
        table=settings.CLICKHOUSE_TABLE, data=data, column_names=_CLICKHOUSE_COLUMNS
    )
