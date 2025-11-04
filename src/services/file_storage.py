import datetime
import re
from pathlib import Path
from typing import List

import orjson
import zstandard
from genie_flow_invoker.doc_proc import ChunkedDocument
from loguru import logger
from pydantic import TypeAdapter

from models import QueryDefinition, Post, QueryResultsBatch, ChunkedDocumentsBatch


def _create_filepath(
        path: Path,
        prefix: str,
        marketplace: str,
        query_config_file_hash: str,
        batch_number: int,
) -> Path:
    marketplace_safe = re.sub(r'[\\/:\s]+', '_', marketplace)
    filename = (
        f"{prefix}-{query_config_file_hash}-"
        f"{marketplace_safe}-"
        f"{batch_number:03}.json"
    )
    return path / filename


def _write_model(filepath: Path, model: dict) -> Path:
    payload = orjson.dumps(model)
    compressed_filepath = filepath.parent / (filepath.name + ".zst")
    with open(compressed_filepath, "wb") as f:
        with zstandard.ZstdCompressor().stream_writer(f) as compressor:
            compressor.write(payload)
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
        query_definition.marketplace,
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
        with zstandard.ZstdDecompressor().stream_reader(f) as decompressor:
            batch_json = decompressor.read()
    return QueryResultsBatch.model_validate_json(batch_json)


def write_chunked_documents(
        path: Path,
        query_definition: QueryDefinition,
        query_config_file_hash: str,
        chunked_documents: List[ChunkedDocument],
        prefix: str,
        batch_number: int,
) -> Path:
    filepath = _create_filepath(
        path,
        prefix,
        query_definition.marketplace,
        query_config_file_hash,
        batch_number,
    )
    logger.info(
        "Writing {nr_posts} to '{filepath}'",
        nr_posts=len(chunked_documents),
        filepath=filepath,
    )

    batch = ChunkedDocumentsBatch(
        query_config_file_hash=query_config_file_hash,
        run_timestamp=datetime.datetime.now(datetime.timezone.utc),
        query_definition=query_definition,
        output_file=filepath.name,
        batch_nr=batch_number,
        nr_posts=len(chunked_documents),
        chunked_documents=chunked_documents,
    )
    return _write_model(filepath, batch.model_dump(mode="json"))


def read_chunked_documents_batch(path: Path) -> ChunkedDocumentsBatch:
    with open(path, "rb") as f:
        with zstandard.ZstdDecompressor().stream_reader(f) as decompressor:
            batch_json = decompressor.read()
    return ChunkedDocumentsBatch.model_validate_json(batch_json)
