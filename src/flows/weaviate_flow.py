import datetime
from pathlib import Path
from typing import Optional

from loguru import logger
from prefect import task

import sys
sys.path.append(str(Path(__file__).resolve().parent.parent)) # need to run as script
from services.weaviate_services import persist_into_weaviate
from services.file_storage import read_chunked_documents


@task
def persist_to_weaviate(
    chunked_documents_filepath: Path,
    batch_size: int = 1000,
    tenant_name: Optional[str] = None
) -> dict:
    start_time = datetime.datetime.now(datetime.timezone.utc)
    tagging_result_batch = read_chunked_documents(chunked_documents_filepath)
    chunked_documents = tagging_result_batch.chunked_documents
    persist_into_weaviate(
        chunked_documents=chunked_documents,
        batch_size=batch_size,
        tenant_name=tenant_name
    )
    persisting_summary = {
        "filepath": str(chunked_documents_filepath),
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
    parser.add_argument("--batch_size", required=False, default=1000, type=int, help="Batch size for persisting documents.")
    parser.add_argument("--tenant_name", required=False, default=None, help="Tenant name for Weaviate.")
    args = parser.parse_args()

    input_folder = Path(args.input)
    batch_size = args.batch_size
    tenant_name = args.tenant_name


    print(
        f"\n====\n"
        f"Processing files in folder: {input_folder},"
        f"with batch size: {batch_size},"
        f"Using tenant name: {tenant_name}"
        f"\n====\n"
    )

    for file_path in input_folder.glob("*.json.zst"):
        persist_to_weaviate(
            chunked_documents_filepath=file_path,
            batch_size=batch_size, # will be at max the number of chunked docs per file
            tenant_name=tenant_name
        )