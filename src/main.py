import datetime
import hashlib
import json
import time
from pathlib import Path
import sys
from typing import List, Tuple, Dict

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
from flows.ingest import ingest_tagged_posts
from flows.extract import extract_query
from flows.tag import tag_posts
from flows.tag_ingest import tag_ingest_directory
from flows.vast import start_processing_cluster, teardown_processing_cluster
from models import QueryDefinition, IngestionSummary
from params import parse_params
from settings import settings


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


def start_vast_clusters(vast_filters_path: Path) -> tuple[PrefectFuture[Dict], PrefectFuture[Dict]]:
    """
    Submit the start a farm of Vast.ai servers, as defined in the settings.
    Returns a tuple of futures for both the tagging and embeddings weight dictionaries.
    """
    with open(vast_filters_path) as f:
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

    return tagging_cluster_weights, embedding_cluster_weights


def teardown_vast_clusters(
        tagging_cluster: PrefectFuture[Dict],
        embedding_cluster: PrefectFuture[Dict],
):
    """
    Tear down the vast servers. Needs the weights for both tagging and embedding servers.
    """
    embedding_servers = embedding_cluster.result()
    tagging_servers = tagging_cluster.result()

    remove_embedding_backend.submit(embedding_servers).result()
    teardown_processing_cluster.submit(embedding_servers).result()
    remove_tagging_backend.submit(tagging_servers).result()
    teardown_processing_cluster.submit(tagging_servers).result()


def submit_day_queries(
    run_date: datetime.datetime,
    output_dir: Path,
    query_definitions: List[QueryDefinition],
    config_file_hash: str,
) -> List[PrefectFuture[List[Path]]]:
    """
    Submit queries for all the query definitions given, for the given run_date.
    Batched data will be stored into the given output_dir with the prefix "posts".

    Returns a list of PrefectFuture[List[Path]] as futures for where the query
    batches data will be stored.
    """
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

    return extracted_batches_futures


def submit_tag_and_ingest(
    extracted_batches: List[Path],
    tagging_cluster,
    embedding_cluster,
) -> List[PrefectFuture[IngestionSummary]]:
    """
    Submit tagging and subsequent ingestion tasks for all given extracted batches.

    Returns a list of PrefectFuture[IngestionSummary] which will complete one by one,
    when tagging and ingestion of that batch has completed.
    """
    ingested_batch_futures: List[PrefectFuture[IngestionSummary]] = []

    logger.info(
        "Starting tagging and ingesting for {nr_files} files",
        nr_files=len(extracted_batches),
    )

    for i, extracted_batch in enumerate(extracted_batches):
        tagged_batch_future = tag_posts.submit(
            posts_file=extracted_batch,
            tagging_cluster_weights=tagging_cluster,
            embedding_cluster_weights=embedding_cluster,
        )

        ingested_batch_future = ingest_tagged_posts.submit(
            tagged_batch_future,
            extracted_batch,
        )
        ingested_batch_futures.append(ingested_batch_future)

        # prevent overwhelming the infrastructure
        if i % 20 == 0:
            time.sleep(1)

    return ingested_batch_futures


def wait_for_ingested_batched(
    ingested_batch_futures: List[PrefectFuture[IngestionSummary]]
) -> List[IngestionSummary]:
    """
    Wait for ingestion tasks to complete. Returns a list of IngestionSummary objects.
    """
    ingested_batches: List[IngestionSummary] = []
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
    """
    This flow takes in a path to a query definition file, a start and end date and
    an output directory path. It then iterates over the query definitions, creates
    a directory for each of these and starts pulling in that query into that directory
    for all the posts between start_date (inclusive) and end_date (exclusive).

    The end result is a set of directories, each with the unique name of a query
    definition, with batches of downloaded posts inside it.

    The pipeline returns a list of file paths of the downloaded queries.
    """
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

    extracted_batches_futures: List[PrefectFuture[List[Path]]] = []
    for i, query_definition in enumerate(query_definitions):
        query_definition_path = out_path.joinpath(query_definition.unique_query_name)
        query_definition_path.mkdir(parents=True, exist_ok=False)
        extracted_batches_future = (
            extract_query
            .with_options(retries=3, retry_delay_seconds=15)
            .submit(
                f"DOWNLOAD QUERY '{query_definition.unique_query_name}'"
                f" {start_date.date().isoformat()} - {end_date.date().isoformat()}",
                out_path=query_definition_path,
                config_file_hash=config_file_hash,
                query_definition=query_definition,
                start_date=start_date,
                end_date=end_date,
            )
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
def tag_ingest_pipeline(
    in_path: Path,
    start_date: datetime.datetime,
    end_date: datetime.datetime,
) -> List[IngestionSummary]:
    """
    This pipeline reads posts from directories in the given in_path directory. It
    expects these directories to have the ISO name of a date and contain posts for
    different marketplaces that are published on that date.

    These posts are then tagged and ingested. The resulting tagged ChunkedDocuments
    are stored next to their source file, with the prefix 'tagged'. Ingestion is done
    into Clickhouse, Weaviate and the Google Bucket. Also, the raw posts files are
    stored into that Google Bucket.

    This function returns a list of IngestionSummary objects, one for each batch.
    """
    logger.info(
        "Starting TAG INGEST PIPELINE reading from {in_path} "
        "between {from_date} and {to_date}",
        in_path=in_path,
        from_date=start_date,
        to_date=end_date,
    )
    tagging_cluster, embedding_cluster = start_vast_clusters(Path("vast-filters.json"))

    ingested_batches_futures: List[PrefectFuture[List[IngestionSummary]]] = []

    run_date = end_date - datetime.timedelta(days=1)
    while run_date >= start_date:
        logger.info(
            "Submitting tagging and ingesting posts from {run_date}",
            run_date=run_date.isoformat(),
        )
        source_path = in_path.joinpath(run_date.date().isoformat())
        if not source_path.exists():
            logger.warning(
                "Directory {source_path} for {run_date} does not exist; ignoring",
                source_path=source_path,
                run_date=run_date.date().isoformat(),
            )
            continue

        ingested_batches_future = tag_ingest_directory.submit(
            source_path,
            tagging_cluster,
            embedding_cluster,
        )
        ingested_batches_futures.append(ingested_batches_future)
        run_date -= datetime.timedelta(days=1)

        # prevent stampeding
        if (run_date.date().weekday() % 2) == 0:
            time.sleep(1)

    ingested_batches: List[IngestionSummary] = []
    for ingested_batch_future in as_completed(ingested_batches_futures):
        try:
            ingested_batch = ingested_batch_future.result()
        except Exception:
            logger.error("Failed to ingest directory; ignoring")
            continue
        else:
            ingested_batches.extend(ingested_batch)

    teardown_vast_clusters(tagging_cluster, embedding_cluster)

    return ingested_batches


@flow(task_runner=ConcurrentTaskRunner())
def query_tag_ingest_pipeline(
    config_filepath: Path,
    out_path: Path,
    start_date: datetime.datetime,
    end_date: datetime.datetime,
) -> List[IngestionSummary]:
    """
    This flow expects a path to a query definition file, a start and end date and
    a directory to store data into. It then iterates over the days between start
    date (including) and end date (excluding). Iteration is done from end date
    backwards in time towards start date. For every day, it will create a
    directory inside the output path, with the date of that day. Then, for each of
    these days, it will download the queries from the query definition file, and
    store them in that day's directory as posts.

    These files are also passed into the tagging and ingestion pipeline. Tagging
    will produce tagging files (next to their original posts files) that will
    have the ChunkedDocuments with meta-data and embeddings.

    Finally, these Chunked Documents are ingested into Clickhouse, Weaviate and
    stored into a Google bucket. Also, the raw posts files are stored into that
    Google bucket.

    The pipeline returns a list of IngestionSummary objects.
    """
    logger.info(
        "Starting pipeline reading from {config_filepath} "
        "between {start_date} and {end_date}",
        config_filepath=config_filepath,
        start_date=start_date,
        end_date=end_date,
    )

    tagging_cluster, embedding_cluster = start_vast_clusters(Path("vast-filters.json"))
    config_file_hash, query_definitions = read_query_configs(config_filepath, start_date)

    # Extract batches from the Brandwatch queries
    clear_queries.fn()

    all_ingested_batches: List[IngestionSummary] = []

    run_date = end_date - datetime.timedelta(days=1)
    while run_date >= start_date:
        out_path_date = out_path.joinpath(run_date.date().isoformat())
        out_path_date.mkdir(exist_ok=False)

        extracted_batches_futures = submit_day_queries(
            run_date,
            out_path_date,
            query_definitions,
            config_file_hash,
        )

        ingested_batch_futures: List[PrefectFuture[IngestionSummary]] = []
        for extracted_batches_future in as_completed(extracted_batches_futures):
            try:
                extracted_batches = extracted_batches_future.result()
            except Exception:
                logger.error("Failed to extract batches; ignoring")
                continue

            ingested_batch_futures.extend(
                submit_tag_and_ingest(
                    extracted_batches,
                    tagging_cluster,
                    embedding_cluster,
                )
            )

        ingested_batches = wait_for_ingested_batched(ingested_batch_futures)
        all_ingested_batches.extend(ingested_batches)

        run_date -= datetime.timedelta(days=1)

    teardown_vast_clusters(tagging_cluster, embedding_cluster)

    return all_ingested_batches


if __name__ == "__main__":# in main
    prog_pars = parse_params(sys.argv[1:])

    logger.info(
        "Starting a data ingestion pipeline between {from_date} to {to_date}",
        from_date=prog_pars.from_date.isoformat(),
        to_date=prog_pars.to_date.isoformat(),
    )
    if prog_pars.query_only:
        logger.info(
            "Starting a Query Only flow "
            "reading query definitions from {query_definition_path} "
            "writing output to {output_path}",
            query_definition_path=prog_pars.query_definition_path,
            output_path=prog_pars.output_path,
        )
        post_paths = query_pipeline(
            prog_pars.query_definition_path,
            prog_pars.output_path,
            prog_pars.from_date,
            prog_pars.to_date,
        )
        logger.info(
            "Finished the query download pipeline between {from_date} to {to_date}",
            from_date=prog_pars.from_date.isoformat(),
            to_date=prog_pars.to_date.isoformat(),
        )
        for post_path in post_paths:
            print(post_path)
    elif prog_pars.tag_ingest_only:
        logger.info(
            "Starting a Tag Ingest Only flow "
            "reading extracted posts from {extracted_posts_path}",
            extracted_posts_path=prog_pars.input_path,
        )
        ingestion_summaries = tag_ingest_pipeline(
            prog_pars.input_path,
            prog_pars.from_date,
            prog_pars.to_date,
        )
        for summary in ingestion_summaries:
            print(summary.model_dump_json(indent=2))
    else:
        ingestion_summaries = query_tag_ingest_pipeline(
            prog_pars.query_definition_path,
            prog_pars.output_path,
            prog_pars.from_date,
            prog_pars.to_date,
        )
        logger.info(
            "Finished the data ingestion pipeline between {from_date} to {to_date}",
            from_date=prog_pars.from_date.isoformat(),
            to_date=prog_pars.to_date.isoformat(),
        )
        for summary in ingestion_summaries:
            print(summary.model_dump_json(indent=2))
