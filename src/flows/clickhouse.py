import datetime
from pathlib import Path
from typing import Tuple

from loguru import logger
from prefect import task

from models import DatabaseInsertSummary
from services.clickhouse import persist_into_clickhouse, transform_to_dataframe
from services.google_bucket import read_chunked_documents_from_gcs
from services.file_storage import read_chunked_documents

_CLICKHOUSE_COLUMNS = (
    "chunk_id",
    "source",
    "country_code",
    "marketplace",
    "domain",  # New in schema
    "product_category",
    "sentiment_overall",
    "sentiment_trust",
    "sentiment_usability",
    "sentiment_transparency",
    "sentiment_value",
    "sentiment_connection",
    "author_role", 
    "mentions_share", # changed in schema
    "reach_share", # changed in schema
    "publication_timestamp",
)


@task
def persist_to_clickhouse_from_file(
        chunked_documents_filepath: Path,
        clickhouse_columns: Tuple = _CLICKHOUSE_COLUMNS,
) -> DatabaseInsertSummary:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    chunked_documents = read_chunked_documents(chunked_documents_filepath)
    data = transform_to_dataframe(chunked_documents.chunked_documents, clickhouse_columns)
    query_summary = persist_into_clickhouse(data, clickhouse_columns)
    persisting_summary = DatabaseInsertSummary(
        source_file=chunked_documents_filepath,
        nr_rows=len(data),
        duration_seconds=(
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
        summary=query_summary.summary,
    )
    logger.info(
        "Persisting {nr_rows} rows from '{source_file}' "
        "into ClickHouse took {duration_seconds} seconds",
        nr_rows=persisting_summary.nr_rows,
        source_file=persisting_summary.source_file,
        duration_seconds=persisting_summary.duration_seconds,
    )
    return persisting_summary


@task
def persist_to_clickhouse_from_google(
    blob_name: str,
    clickhouse_columns: Tuple = _CLICKHOUSE_COLUMNS,
) -> DatabaseInsertSummary:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    chunked_documents = read_chunked_documents_from_gcs(blob_name)
    data = transform_to_dataframe(
        chunked_documents.chunked_documents,
        clickhouse_columns,
    )
    query_summary = persist_into_clickhouse(data, clickhouse_columns)
    persisting_summary = DatabaseInsertSummary(
        source_file=blob_name,
        nr_rows=query_summary.written_rows,
        duration_seconds=(
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
        summary=query_summary.summary,
    )
    logger.info(
        "Persisting {nr_rows} rows from '{source_file}' "
        "into ClickHouse took {duration_seconds} seconds",
        nr_rows=persisting_summary.nr_rows,
        source_file=persisting_summary.source_file,
        duration_seconds=persisting_summary.duration_seconds,
    )
    return persisting_summary
