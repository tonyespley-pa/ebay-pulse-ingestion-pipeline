import datetime
import re
from pathlib import Path
from typing import List

import orjson
import zstandard
from loguru import logger

from models import QueryDefinition, Post, QueryResultsBatch


def write_post_batch(
        path: Path,
        query_config_file_hash: str,
        query_definition: QueryDefinition,
        posts: List[Post],
        batch_number: int,
) -> Path:
    marketplace_safe = re.sub(r'[\\/:\s]+', '_', query_definition.marketplace)
    filename = (
        f"posts-{query_config_file_hash}-"
        f"{marketplace_safe}-"
        f"{batch_number:03}.json"
    )
    file_path = Path.joinpath(Path(path), Path(filename))
    logger.info(
        "Writing {nr_posts} to '{file_path}'",
        nr_posts=len(posts),
        file_path=file_path,
    )

    batch = QueryResultsBatch(
        query_config_file_hash=query_config_file_hash,
        run_timestamp=datetime.datetime.now(datetime.timezone.utc),
        query_definition=query_definition,
        output_file=filename,
        batch_nr=batch_number,
        nr_posts=len(posts),
        posts=posts,
    )
    payload = orjson.dumps(batch.model_dump(mode="json"))
    compressor = zstandard.ZstdCompressor()
    batch_json_compressed = compressor.compress(payload)
    compressed_filepath = file_path.parent / (file_path.name + ".zst")
    with open(compressed_filepath, "wb") as f:
        f.write(batch_json_compressed)

    return compressed_filepath


def read_post_batch(filepath: Path) -> QueryResultsBatch:
    with open(filepath, "rb") as f:
        batch_json_compressed = f.read()
    decompressor = zstandard.ZstdDecompressor()
    batch_json = decompressor.decompress(batch_json_compressed)
    return QueryResultsBatch.model_validate_json(batch_json)
