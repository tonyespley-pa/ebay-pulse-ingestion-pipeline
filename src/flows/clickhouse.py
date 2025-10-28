from pathlib import Path

from prefect import task

from services.clickhouse import tansform_to_dataframe
from services.file_storage import read_chunked_documents


@task
def persist_to_clickhouse(chunked_document_filepath: Path):
    chunked_documents = read_chunked_documents(chunked_document_filepath)

    for chunked_document in chunked_documents:
        data = tansform_to_dataframe(chunked_document)
        persist_to_clickhouse(data)
