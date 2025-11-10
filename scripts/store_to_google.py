import argparse
import sys
from pathlib import Path

# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from flows.google_bucket import persist_to_google, read_from_google
from services.google_bucket import get_blob_names


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Persist chunked documents in JSON files to Google Cloud Storage.")
    parser.add_argument("--input", required=True, help="Input folder containing JSON files.")
    args = parser.parse_args()

    input_folder = Path(args.input)

    for file_path in input_folder.glob("*.json.zst"):
        persist_to_google.fn(chunked_documents_filepath=file_path)

    # BLOBS_TO_READ = 5
    # blob_names = get_blob_names()
    # for blob_name in blob_names[:BLOBS_TO_READ]:
    #     chunked_documents, persisting_summary = read_from_google(blob_name=blob_name)
    #     print(f"Read blob '{blob_name}' with summary: {persisting_summary}")
    #     print(f"Number of chunked documents: {len(chunked_documents.chunked_documents)}")
    #     print(chunked_documents.chunked_documents[:1])  # Print first document as sample