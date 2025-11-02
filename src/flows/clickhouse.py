import datetime
from pathlib import Path
from typing import Tuple

from loguru import logger
from prefect import task

import sys
sys.path.append(str(Path(__file__).resolve().parent.parent)) # need to run as script
from services.clickhouse import persist_into_clickhouse, transform_to_dataframe
from services.file_storage import read_chunked_documents

_CLICKHOUSE_COLUMNS = (
    "post_id",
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
def persist_to_clickhouse(chunked_documents_filepath: Path, clickhouse_columns: Tuple = _CLICKHOUSE_COLUMNS) -> dict:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    chunked_documents = read_chunked_documents(chunked_documents_filepath)
    data = transform_to_dataframe(chunked_documents.chunked_documents, clickhouse_columns)
    persist_into_clickhouse(data, clickhouse_columns)
    persisting_summary = {
        "filepath": str(chunked_documents_filepath),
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

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Persist chunked documents in JSON files to ClickHouse.")
    parser.add_argument("--input", required=True, help="Input folder containing JSON files.")
    args = parser.parse_args()

    input_folder = Path(args.input)

    clickhouse_columns = (
        "simhash",          # using simhash as in the old schema
        "source",
        "country_code",
        "marketplace",
        "product_category",
        "sentiment_overall",
        "sentiment_trust",
        "sentiment_usability",
        "sentiment_transparency",
        "sentiment_value",
        "sentiment_connection",
        "author_role",
        "mentions",         # Using mentions as in the old schema
        "reach",            # Using reach as in the old schema
        "publication_timestamp",
    )

    for file_path in input_folder.glob("*.json.zst"):
        persist_to_clickhouse.fn(
            chunked_documents_filepath=file_path,
            clickhouse_columns=clickhouse_columns
        )