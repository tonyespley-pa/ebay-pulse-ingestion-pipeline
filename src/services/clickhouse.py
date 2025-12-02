from typing import List, Optional, Tuple

import multiprocessing as mp
import clickhouse_connect
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.summary import QuerySummary
from genie_flow_invoker.doc_proc import ChunkedDocument

from settings import settings

# singleton pattern with semaphore
_CLICKHOUSE_CLIENT: Optional[Client] = None
_LOCK = mp.Lock()


def map_to_tuple(d: dict, clickhouse_columns: Tuple) -> Tuple:
    return tuple(d.get(key, "") for key in clickhouse_columns)


def transform_to_dataframe(
    chunked_documents: List[ChunkedDocument], clickhouse_columns: Tuple
) -> List[Tuple]:
    # Transform ChunkedDocument objects into a list of tuples
    result = []
    for doc in chunked_documents:
        document_metadata = doc.document_metadata or {}
        for chunk in doc.chunks:
            if chunk.hierarchy_level == 1:  # only level 1 chunks
                flattened_dict = document_metadata.copy()
                flattened_dict["chunk_id"] = chunk.chunk_id
                flattened_dict.update(
                    chunk.custom_properties if chunk.custom_properties else {}
                )
                result.append(map_to_tuple(flattened_dict, clickhouse_columns))
    return result


def get_clickhouse_client() -> Client:
    global _CLICKHOUSE_CLIENT
    with _LOCK:
        if _CLICKHOUSE_CLIENT is None:
            _CLICKHOUSE_CLIENT = clickhouse_connect.get_client(
                # get from pydantic settings
                interface=settings.CLICKHOUSE_INTERFACE,
                host=settings.CLICKHOUSE_HOST,
                port=settings.CLICKHOUSE_PORT,
                password=settings.CLICKHOUSE_PASSWORD,
                username=settings.CLICKHOUSE_USERNAME,
                database=settings.CLICKHOUSE_DATABASE,
                autogenerate_session_id=False,
            )

    return _CLICKHOUSE_CLIENT


def persist_into_clickhouse(data: List[Tuple], clickhouse_columns: Tuple) -> QuerySummary:
    client = get_clickhouse_client()
    query_summary = client.insert(
        table=settings.CLICKHOUSE_TABLE, data=data, column_names=clickhouse_columns
    )
    return query_summary
