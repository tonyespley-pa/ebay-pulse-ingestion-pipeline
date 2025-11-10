from pathlib import Path
import sys
from tqdm import tqdm


# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from services.google_bucket import get_blob_names
from flows.clickhouse import persist_to_clickhouse_from_google


if __name__ == "__main__":
    import argparse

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
        persist_to_clickhouse_from_google.fn(
            blob_name=blob_name,
            clickhouse_columns=clickhouse_columns
        )