from pathlib import Path
import sys
from tqdm import tqdm


# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from services.google_bucket import get_blob_names
from flows.clickhouse import persist_to_clickhouse_from_google


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Persist chunked documents in JSON files to ClickHouse.")
    parser.add_argument("--filter_path", required=True, help="the path to the files in the blob.")
    args = parser.parse_args()

    filter_path = Path(args.filter_path)


    blob_names = get_blob_names(prefix=str(filter_path))
    if blob_names == []:
        print(f"No blobs found with prefix: {filter_path}")
        sys.exit(0)
    # 2025-11-10/05-transformed_old_schema/
    for blob_name in tqdm(blob_names, desc="Processing blobs"):
        try:
            summary = persist_to_clickhouse_from_google.fn(
                blob_name=blob_name,
            )
            print(f"Persisted blob '{blob_name}' to ClickHouse: {summary.nr_rows} rows in {summary.duration_seconds} seconds, with summary: {summary.summary}")
        except Exception as e:
            print(f"Error processing blob '{blob_name}': {e}")