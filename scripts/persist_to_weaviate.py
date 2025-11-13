from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from tqdm import tqdm
from flows.weaviate_flow import persist_to_weaviate_from_google
from services.google_bucket import get_blob_names


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Persist chunked documents in JSON files to Weaviate.")
    parser.add_argument("--filter_path", required=True, help="the path to the files in the blob.")
    parser.add_argument("--batch_size", required=False, default=1000, type=int, help="Batch size for persisting documents.")
    parser.add_argument("--tenant_name", required=False, default=None, help="Tenant name for Weaviate.")
    args = parser.parse_args()

    filter_path = args.filter_path
    batch_size = args.batch_size
    tenant_name = args.tenant_name


    print(
        f"\n====\n"
        f"Processing files in folder: {filter_path},"
        f"with batch size: {batch_size},"
        f"Using tenant name: {tenant_name}"
        f"\n====\n"
    )

    blob_names = get_blob_names(prefix=str(filter_path))
    if blob_names == []:
        print(f"No blobs found with prefix: {filter_path}")
        sys.exit(0)
    # 2025-11-10/05-transformed_old_schema/
    for blob_name in tqdm(blob_names, desc="Processing blobs"):
        persist_to_weaviate_from_google.fn(
            blob_name=blob_name,
            batch_size=batch_size, # will be at max the number of chunked docs per file
            tenant_name=tenant_name
        )