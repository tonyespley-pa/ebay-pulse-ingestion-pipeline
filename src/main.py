import datetime
import hashlib
import json
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import List, Set, Tuple, Dict, Iterable

import pytimeparse
from loguru import logger
from prefect import flow
from prefect.futures import PrefectFuture, wait, as_completed
from prefect.task_runners import ConcurrentTaskRunner
from pyexpat.errors import messages

from flows.ha_proxy import (
    configure_tagging_backend,
    configure_embedding_backend,
    remove_tagging_backend,
    remove_embedding_backend,
)
from flows.ingest import (
    clear_queries,
    tagging_embedding,
)
from flows.vast import start_processing_cluster, tear_down_processing_cluster
from models import QueryDefinition
from settings import settings


def create_query_definitions(query_configs: List[Dict]) -> List[QueryDefinition]:
    logger.info("Creating {nr_queries} queries", nr_queries=len(query_configs))

    return [
        QueryDefinition(
            marketplace=query_config.get("name"),
            query=query_config.get("booleanQuery"),
            # TODO using defaults now, may want to specify in config
        )
        for query_config in query_configs
    ]


# @flow(task_runner=ConcurrentTaskRunner())
# def pipeline(
#         config_filepath: Path,
#         out_path: Path,
#         start_date: datetime.date,
#         end_date: datetime.date,
# ) -> Tuple[List[Path], List[Path]]:
#     logger.info(
#         "Starting pipeline reading from {config_filepath} "
#         "between {start_date} and {end_date}",
#         config_filepath=config_filepath,
#         start_date=start_date,
#         end_date=end_date,
#     )
#     with open(config_filepath) as f:
#         file_content = f.read()
#
#     config_file_hash = hashlib.md5(file_content.encode("utf-8")).hexdigest()
#     query_config = json.loads(file_content)
#     query_definitions = create_query_definitions(query_configs=query_config)
#     clear_queries()
#
#     servers_future = start_processing_cluster.submit(
#         nr_required_gpus=settings.NR_TAGGING_GPUS,
#         image=settings.TAGGER_IMAGE,
#     )
#
#     ingestion_futures = [
#         ingestion_pipeline.submit(
#             out_path,
#             query_definition,
#             config_file_hash,
#             start_date,
#             end_date,
#             settings.BATCH_SIZE,
#             servers_future,
#         )
#         for query_definition in query_definitions
#     ]
#
#     post_results: List[Path] = []
#     tagged_results: List[Path] = []
#
#     for completed_ingestion in as_completed(ingestion_futures):
#         try:
#             post_filepaths, tagged_filepaths = completed_ingestion.result()
#         except Exception as e:
#             logger.error(
#                 "Task failed to run '{task_name}' with id '{task_id}'",
#                 task_name=getattr(completed_ingestion, "name", "<unknown>"),
#                 task_id=getattr(completed_ingestion, "task_run_id", "<unknown>"),
#             )
#             logger.exception(e)
#         else:
#             post_results.extend(post_filepaths)
#             tagged_results.extend(tagged_filepaths)
#         finally:
#             ingestion_futures.remove(completed_ingestion)
#             del completed_ingestion
#
#     return post_results, tagged_results


def create_input_blocks(
    all_input_files: Iterable[Path],
) -> Dict[str, List[Path]]:
    """
    Create a list of lists of logical blocks of input files
    """
    filename_parter = re.compile(r"([a-z]*)-([0-9a-f]*)-([^-]*)-(\d+)\.json.zst")
    files_by_marketplace = defaultdict(list)
    for filepath in all_input_files:
        file_parts = filename_parter.search(filepath.name)
        if file_parts is None:
            logger.error("Could not pert files {filepath}", filepath=filepath)
            raise RuntimeError("Could not pert files {filepath}")
        files_by_marketplace[file_parts.group(3)].append(filepath)
    return files_by_marketplace


@flow
def tagging_embedding_pipeline(
        out_path: Path,
        config_file_hash: str,
        filter_specs_map: Dict,
) -> List[Path]:
    tagging_servers_future = start_processing_cluster.submit(
        filter_specs=filter_specs_map["tagging"],
        nr_required_gpus=settings.NR_TAGGING_GPUS,
        image=settings.TAGGER_IMAGE,
        label=settings.VASTAI_LABEL_BASE + " Tagging"
    )
    embedding_servers_future = start_processing_cluster.submit(
        filter_specs=filter_specs_map["embedding"],
        nr_required_gpus=settings.NR_EMBEDDING_GPUS,
        image=settings.EMBEDDER_IMAGE,
        label=settings.VASTAI_LABEL_BASE + " Embedding",
    )

    configure_tagging_backend.fn(tagging_servers_future)
    configure_embedding_backend.fn(embedding_servers_future)

    tagging_embedding_futures: List[PrefectFuture[List[Path]]] = []
    file_blocks = create_input_blocks(out_path.glob(f"posts-{config_file_hash}*.zst"))
    for marketplace, file_block in file_blocks.items():
        future = tagging_embedding.submit(
            out_path,
            file_block,
            config_file_hash,
            marketplace,
        )
        tagging_embedding_futures.append(future)

    tagged_embedded_filepaths: List[Path] = []
    for future in tagging_embedding_futures:
        try:
            paths = future.result()
        except Exception as e:
            logger.error(
                "Tagging Embedding Error {e}",
                e=f"{e.__class__.__name__}: {str(e)}"
            )
        else:
            tagged_embedded_filepaths.extend(paths)

    remove_tagging_backend.fn(tagging_servers_future)
    remove_embedding_backend.fn(embedding_servers_future)

    tear_down_futures = [
        tear_down_processing_cluster.submit(servers)
        for servers in [tagging_servers_future, embedding_servers_future]
    ]
    for future in tear_down_futures:
        try:
            future.wait()
        except Exception as e:
            logger.error("Failed to tear down a cluster")

    return tagged_embedded_filepaths


# def main(since: str):
    # since_seconds = pytimeparse.parse(since)
    # end_date = datetime.date.today()
    # start_date = end_date - datetime.timedelta(seconds=since_seconds)
    # output_files = pipeline(
    #     Path("query_list_small.json"),
    #     Path("output"),
    #     start_date,
    #     end_date,
    # )
    # print(output_files)

def only_tagging_main(config_file_hash: str):
    with open("vast-filters.json") as f:
        filter_specs_map = json.load(f)

    tagged_filepaths = tagging_embedding_pipeline(
        Path("output"),
        config_file_hash,
        filter_specs_map=filter_specs_map,
    )
    print(tagged_filepaths)

if __name__ == "__main__":
    # main(sys.argv[1] if len(sys.argv) > 1 else "2d")
    only_tagging_main(config_file_hash="285c12da0666aa142f183f6ce9026b8d")
