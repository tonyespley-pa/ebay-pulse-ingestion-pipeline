import datetime
import hashlib
import re
from pathlib import Path
from typing import List

import orjson
import zstandard
from genie_flow_invoker.doc_proc import ChunkedDocument
from loguru import logger

from models import QueryDefinition, Post, QueryResultsBatch, TaggingResultsBatch


def _create_filepath(
    path: Path,
    prefix: str,
    query_definition: QueryDefinition,
    query_config_file_hash: str,
    batch_number: int,
) -> Path:
    marketplace_safe = re.sub(r"[^A-Za-z0-9]+", "_", query_definition.marketplace)
    query_hash = hashlib.md5(
        (query_definition.query + ",".join(query_definition.content_sources)).encode("utf-8")
    ).hexdigest()
    filename = (
        f"{prefix}-{query_config_file_hash}-"
        f"{marketplace_safe}-"
        f"{query_hash}-"
        f"{batch_number:03}.json"
    )
    return path / filename


def _write_model(filepath: Path, model: dict) -> Path:
    payload = orjson.dumps(model)
    compressor = zstandard.ZstdCompressor()
    model_json_compressed = compressor.compress(payload)
    compressed_filepath = filepath.parent / (filepath.name + ".zst")
    with open(compressed_filepath, "wb") as f:
        f.write(model_json_compressed)
    return compressed_filepath


def write_post_batch(
    path: Path,
    query_config_file_hash: str,
    query_definition: QueryDefinition,
    posts: List[Post],
    batch_number: int,
) -> Path:
    filepath = _create_filepath(
        path,
        "posts",
        query_definition,
        query_config_file_hash,
        batch_number,
    )
    logger.info(
        "Writing {nr_posts} posts to '{filepath}'",
        nr_posts=len(posts),
        filepath=filepath,
    )

    batch = QueryResultsBatch(
        query_config_file_hash=query_config_file_hash,
        run_timestamp=datetime.datetime.now(datetime.timezone.utc),
        query_definition=query_definition,
        output_file=filepath.name,
        batch_nr=batch_number,
        nr_posts=len(posts),
        posts=posts,
    )
    return _write_model(filepath, batch.model_dump(mode="json"))


def read_post_batch(filepath: Path) -> QueryResultsBatch:
    with open(filepath, "rb") as f:
        batch_json_compressed = f.read()
    decompressor = zstandard.ZstdDecompressor()
    batch_json = decompressor.decompress(batch_json_compressed)
    return QueryResultsBatch.model_validate_json(batch_json)


def write_chunked_documents(
    path: Path,
    query_definition: QueryDefinition,
    query_config_file_hash: str,
    chunked_documents: List[ChunkedDocument],
    batch_number: int,
    prefix: str,
) -> Path:
    filepath = _create_filepath(
        path,
        prefix,
        query_definition,
        query_config_file_hash,
        batch_number,
    )
    logger.info(
        "Writing {nr_posts} to '{filepath}'",
        nr_posts=len(chunked_documents),
        filepath=filepath,
    )

    batch = TaggingResultsBatch(
        query_config_file_hash=query_config_file_hash,
        run_timestamp=datetime.datetime.now(datetime.timezone.utc),
        query_definition=query_definition,
        output_file=filepath.name,
        batch_nr=batch_number,
        nr_posts=len(chunked_documents),
        chunked_documents=chunked_documents,
    )
    return _write_model(filepath, batch.model_dump(mode="json"))


def read_chunked_documents(filepath: Path) -> TaggingResultsBatch:
    with open(filepath, "rb") as f:
        json_compressed = f.read()
    decompressor = zstandard.ZstdDecompressor()
    batch_json = decompressor.decompress(json_compressed)
    return TaggingResultsBatch.model_validate_json(batch_json)
