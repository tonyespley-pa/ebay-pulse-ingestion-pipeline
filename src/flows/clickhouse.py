import datetime
from pathlib import Path

from loguru import logger
from prefect import task

from services.clickhouse import persist_into_clickhouse, transform_to_dataframe
from services.file_storage import read_chunked_documents


@task
def persist_to_clickhouse(chunked_document_filepath: Path) -> dict:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    chunked_documents = read_chunked_documents(chunked_document_filepath)
    data = transform_to_dataframe(chunked_documents.chunked_documents)
    persist_into_clickhouse(data)
    persisting_summary = {
        "filepath": str(chunked_document_filepath),
        "nr_rows": len(data),
        "duration_seconds": (
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    }
    logger.info(
        "Persisting {nr_rows} rows from '{filepath}' "
        "into ClickHouse took {duration_seconds} seconds",
        **persisting_summary,
    )
    return persisting_summary
