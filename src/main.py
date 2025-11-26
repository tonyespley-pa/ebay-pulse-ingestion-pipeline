import argparse
import datetime
import hashlib
import json
import time
from enum import Enum
from pathlib import Path
import sys
from typing import List, Dict, Optional, Tuple, Sequence

import pytimeparse
from loguru import logger
from prefect import flow
from prefect.futures import as_completed, PrefectFuture
from prefect.task_runners import ConcurrentTaskRunner

from flows.brandwatch import clear_queries
from flows.ha_proxy import (
    configure_tagging_backend,
    configure_embedding_backend,
    remove_embedding_backend,
    remove_tagging_backend,
)
from flows.ingest import extract_query, ingest_tagged_posts
from flows.tag import tag_posts
from flows.vast import start_processing_cluster, teardown_processing_cluster
from models import QueryDefinition, IngestionSummary
from settings import settings


def parse_date_args(args: Sequence[str]) -> Tuple[bool, datetime.datetime, datetime.datetime]:
    """Parse and validate date range command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Process data within a date range.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s --since "2 weeks"
  %(prog)s --query_only --since "2 weeks"
  %(prog)s --since "3 days"
  %(prog)s --from 2024-01-01
  %(prog)s --from 2024-01-01 --to 2024-01-31
  %(prog)s --query_only --from 2024-01-01 --to 2024-01-31
        """
    )

    parser.add_argument(
        "--query_only",
        action="store_true",
        help="Indicates to only run the query part, not tagging and ingesting",
    )

    parser.add_argument(
        '--since',
        type=str,
        help='Time period before today (e.g., "2 weeks", "3 days", "1 month"). '
             'Cannot be combined with --from or --to.'
    )

    parser.add_argument(
        '--from',
        dest='from_date',
        type=str,
        help='Start date in YYYY-MM-DD format. If specified without --to, '
             'end date defaults to today.'
    )

    parser.add_argument(
        '--to',
        dest='to_date',
        type=str,
        help='End date in YYYY-MM-DD format. Requires --from to be specified.'
    )

    parsed_args = parser.parse_args(args)

    if not any([parsed_args.since, parsed_args.from_date]):
        parser.error("You must specify either --since or --from")

    if parsed_args.since and (parsed_args.from_date or parsed_args.to_date):
        parser.error("--since cannot be combined with --from or --to")

    if parsed_args.to_date and not parsed_args.from_date:
        parser.error("--to requires --from to be specified")

    today = datetime.datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)

    from_date: datetime.datetime
    to_date: datetime.datetime

    if parsed_args.since:
        seconds = pytimeparse.parse(parsed_args.since)
        if seconds is None:
            parser.error(f"Invalid time format for --since: '{parsed_args.since}'")

        from_date = today - datetime.timedelta(seconds=seconds)
        to_date = today

    elif parsed_args.from_date:
        try:
            from_date = datetime.datetime.strptime(parsed_args.from_date, '%Y-%m-%d')
        except ValueError:
            parser.error(f"Invalid date format for --from: '{parsed_args.from_date}'. Use YYYY-MM-DD")

        if parsed_args.to_date:
            try:
                to_date = datetime.datetime.strptime(parsed_args.to_date, '%Y-%m-%d')
            except ValueError:
                parser.error(f"Invalid date format for --to: '{parsed_args.to_date}'. Use YYYY-MM-DD")
        else:
            to_date = today
    else:
        # This should never happen due to validation above, but satisfies type checker
        raise ValueError("Invalid argument combination")

    if from_date > to_date:
        parser.error(
            f"--from date ({from_date.date()}) must be before --to date ({to_date.date()})")

    if to_date - from_date < datetime.timedelta(days=1):
        parser.error(
            f"from date and to date must be at least one day apart"
        )

    return parsed_args.query_only, from_date, to_date


def read_query_configs(
    config_filepath: Path,
    start_date: datetime.datetime,
) -> Tuple[str, List[QueryDefinition]]:
    with open(config_filepath) as f:
        file_content = f.read()

    config_file_hash = hashlib.md5(file_content.encode("utf-8")).hexdigest()
    query_configs = json.loads(file_content)

    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))
    for query_config in query_configs:
        query_config["start_date"] = start_date
    query_definitions = [
        QueryDefinition.model_validate(query_config)
        for query_config in query_configs
    ]
    return config_file_hash, query_definitions


def query_and_tag(
    run_date: datetime.datetime,
    output_dir: Path,
    query_definitions: List[QueryDefinition],
    config_file_hash: str,
    tagging_cluster_weights,
    embedding_cluster_weights,
) -> List[IngestionSummary]:
    logger.info(
        "Submitting queries for {run_date}, storing at {output_dir}",
        run_date=run_date,
        output_dir=output_dir,
    )
    extracted_batches_futures: List[PrefectFuture[List[Path]]] = []
    for i, query_definition in enumerate(query_definitions):
        extracted_batches_future = extract_query.submit(
            f"Query '{query_definition.unique_query_name}'"
            f" for {run_date.date().isoformat()}",
            out_path=output_dir,
            config_file_hash=config_file_hash,
            query_definition=query_definition,
            start_date=run_date,
            end_date=run_date + datetime.timedelta(days=1),
        )
        extracted_batches_futures.append(extracted_batches_future)

        # prevent overwhelming the infrastructure
        if i % 50 == 0:
            time.sleep(1)

    # Tag and ingest
    ingested_batch_futures: List[PrefectFuture[IngestionSummary]] = []
    tagged_batch_futures: List[PrefectFuture[Path]] = []
    ingested_batches: List[IngestionSummary] = []
    for extracted_batches_future in as_completed(extracted_batches_futures):
        try:
            extracted_batches = extracted_batches_future.result()
        except Exception:
            logger.error("Failed to extract batches; ignoring")
            continue

        logger.debug(
            "Starting tagging for files: {extracted_batches_files}",
            extracted_batches_files=", ".join(str(file) for file in extracted_batches),
        )

        for i, extracted_batch in enumerate(extracted_batches):
            # submit tagging jobs
            tagged_batch_future = tag_posts.submit(
                config_file_hash=config_file_hash,
                posts_file=extracted_batch,
                tagging_cluster_weights=tagging_cluster_weights,
                embedding_cluster_weights=embedding_cluster_weights,
            )
            tagged_batch_futures.append(tagged_batch_future)

            # submit ingestion jobs
            ingested_batch_future = ingest_tagged_posts.submit(tagged_batch_future, extracted_batch)
            ingested_batch_futures.append(ingested_batch_future)

            # prevent overwhelming the infrastructure
            if i % 20 == 0:
                time.sleep(1)

    for ingested_batch_future in as_completed(ingested_batch_futures):
        try:
            ingested_batch = ingested_batch_future.result()
        except Exception:
            logger.error("Failed to ingest batch; ignoring")
            continue

        ingested_batches.append(ingested_batch)

    return ingested_batches


@flow(task_runner=ConcurrentTaskRunner())
def query_pipeline(
    config_filepath: Path,
    out_path: Path,
    start_date: datetime.datetime,
    end_date: datetime.datetime,
) -> List[Path]:
    logger.info(
        "Starting QUERY PIPELINE reading from {config_filepath} "
        "between {start_date} and {end_date}",
        config_filepath=config_filepath,
        start_date=start_date,
        end_date=end_date,
    )

    config_file_hash, query_definitions = read_query_configs(config_filepath, start_date)

    # Extract batches from the Brandwatch queries
    clear_queries.fn()

    download_path = out_path.joinpath("query_only")

    extracted_batches_futures: List[PrefectFuture[List[Path]]] = []
    for i, query_definition in enumerate(query_definitions):
        query_definition_path = download_path.joinpath(query_definition.unique_query_name)
        query_definition_path.mkdir(parents=True, exist_ok=False)
        extracted_batches_future = extract_query.submit(
            f"DOWNLOAD QUERY '{query_definition.unique_query_name}'"
            f" {start_date.date().isoformat()} - {to_date.date().isoformat()}",
            out_path=query_definition_path,
            config_file_hash=config_file_hash,
            query_definition=query_definition,
            start_date=start_date,
            end_date=end_date,
        )
        extracted_batches_futures.append(extracted_batches_future)

        # prevent overwhelming the infrastructure
        if i % 50 == 0:
            time.sleep(1)

    extracted_batches: List[Path] = []
    for extracted_batch_future in as_completed(extracted_batches_futures):
        try:
            extracted_batch = extracted_batch_future.result()
        except Exception:
            logger.error("Failed to extract batch; ignoring")
            continue
        else:
            extracted_batches.extend(extracted_batch)

    return extracted_batches


@flow(task_runner=ConcurrentTaskRunner())
def query_tag_ingest_pipeline(
    config_filepath: Path,
    out_path: Path,
    start_date: datetime.datetime,
    end_date: datetime.datetime,
) -> List[IngestionSummary]:
    logger.info(
        "Starting pipeline reading from {config_filepath} "
        "between {start_date} and {end_date}",
        config_filepath=config_filepath,
        start_date=start_date,
        end_date=end_date,
    )

    with open("vast-filters.json") as f:
        vast_filters = json.load(f)

    tagging_cluster = start_processing_cluster.submit(
        "tagging",
        vast_filters["tagging"],
        settings.NR_TAGGING_GPUS,
        settings.TAGGER_IMAGE,
        "Tagging",
    )
    tagging_cluster_weights = configure_tagging_backend.submit(tagging_cluster)

    embedding_cluster = start_processing_cluster.submit(
        "embedding",
        vast_filters["embedding"],
        settings.NR_EMBEDDING_GPUS,
        settings.EMBEDDER_IMAGE,
        "Embedding",
    )
    embedding_cluster_weights = configure_embedding_backend.submit(embedding_cluster)

    config_file_hash, query_definitions = read_query_configs(config_filepath, start_date)

    # Extract batches from the Brandwatch queries
    clear_queries.fn()

    all_ingested_batches: List[IngestionSummary] = []
    run_date = end_date - datetime.timedelta(days=1)
    while run_date >= start_date:
        out_path_date = out_path.joinpath(run_date.date().isoformat())
        out_path_date.mkdir(exist_ok=False)
        ingested_batches = query_and_tag(
            run_date=run_date,
            output_dir=out_path_date,
            config_file_hash=config_file_hash,
            query_definitions=query_definitions,
            tagging_cluster_weights=tagging_cluster_weights,
            embedding_cluster_weights=embedding_cluster_weights,
        )
        all_ingested_batches.extend(ingested_batches)
        run_date -= datetime.timedelta(days=1)

    embedding_servers = embedding_cluster.result()
    tagging_servers = tagging_cluster.result()
    
    remove_embedding_backend.submit(embedding_servers).result()
    teardown_processing_cluster.submit(embedding_servers).result()
    remove_tagging_backend.submit(tagging_servers).result()
    teardown_processing_cluster.submit(tagging_servers).result()

    return all_ingested_batches


if __name__ == "__main__":# in main
    query_only, from_date, to_date = parse_date_args(sys.argv[1:])

    logger.info(
        "Starting a data ingestion pipeline between {from_date} to {to_date}",
        from_date=from_date.isoformat(),
        to_date=to_date.isoformat(),
    )
    if query_only:
        post_paths = query_pipeline(
            Path("query_list_all.json"),
            Path("output"),
            from_date,
            to_date,
        )
        for post_path in post_paths:
            print(post_path)
    else:
        ingestion_summaries = query_tag_ingest_pipeline(
            Path("query_list_all.json"),
            Path("output"),
            from_date,
            to_date,
        )
        logger.info(
            "Finished the data ingestion pipeline between {from_date} to {to_date}",
            from_date=from_date.isoformat(),
            to_date=to_date.isoformat(),
        )
        for summary in ingestion_summaries:
            print(summary.model_dump_json(indent=2))
