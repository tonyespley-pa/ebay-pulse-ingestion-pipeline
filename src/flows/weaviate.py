import datetime
from pathlib import Path

from loguru import logger
from prefect import task

from services.weaviate import persist_into_weaviate
from services.file_storage import read_chunked_documents


@task
def persist_to_weaviate(chunked_document_filepath: Path) -> dict:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    tagging_result_batch = read_chunked_documents(chunked_document_filepath)
    chunked_documents = tagging_result_batch.chunked_documents
    persist_into_weaviate(chunked_documents)
    persisting_summary = {
        "filepath": str(chunked_document_filepath),
        "nr_objects": len(chunked_documents),
        "duration_seconds": (
            datetime.datetime.now(datetime.timezone.utc) - start_time
        ).total_seconds(),
    }
    logger.info(
        "Persisting {nr_objects} objects from '{filepath}' "
        "into Weaviate took {duration_seconds} seconds",
        **persisting_summary,
    )
    return persisting_summary


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Persist chunked documents in JSON files to Weaviate.")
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
        persist_to_weaviate(
            chunked_documents_filepath=file_path
        )