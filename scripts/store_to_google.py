import argparse
import sys
from pathlib import Path
from tqdm import tqdm

# Add src directory to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from flows.google_bucket import persist_to_google


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Persist chunked documents in JSON files to Google Cloud Storage.")
    parser.add_argument("--input", required=True, help="Input folder containing JSON files.")
    args = parser.parse_args()

    input_folder = Path(args.input)
    files = list(input_folder.glob("*.json.zst"))

    for file_path in tqdm(files, desc="Uploading files to GCS"):
        persist_to_google.fn(filepath=file_path)