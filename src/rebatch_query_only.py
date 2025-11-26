import argparse
import datetime
import os
from collections import defaultdict
from functools import partial
from multiprocessing import Pool
from pathlib import Path
from typing import Generator, List, Dict

from loguru import logger

from models import Post, QueryResultsBatch
from services.file_storage import read_post_batch, write_post_batch


def input_files(source: Path) -> Generator[Path, None, None]:
    """Yield all the files that are one level down from the given source"""
    for source_dir in source.glob("*"):
        for source_file in source_dir.glob("*"):
            if source_file.is_file():
                yield source_file


def write_new_batches(
        destination: Path,
        batch_size: int,
        input_file: Path,
) -> List[Path]:
    """
    Rebatch the given post_batch into the given batch_size, in a directory named
    after the publication date of the posts.
    """
    post_batch = read_post_batch(input_file)

    new_paths: List[Path] = []

    # split posts into dated lists
    dated_batches: Dict[datetime.date, List[Post]] = defaultdict(list)
    for post in post_batch.posts:
        dated_batches[post.publication_timestamp.date()].append(post)

    # save posts to new files in directories called after publication date
    new_batch_nr = 100000 + 100000 * post_batch.batch_nr
    for run_date in sorted(dated_batches.keys()):
        target_dir = destination.joinpath(run_date.isoformat())
        target_dir.mkdir(parents=True, exist_ok=True)
        while len(dated_batches[run_date]) > 0:
            new_path = write_post_batch(
                target_dir,
                post_batch.query_config_file_hash,
                post_batch.query_definition,
                dated_batches[run_date][:batch_size],
                new_batch_nr,
            )
            del dated_batches[run_date][:batch_size]
            new_batch_nr += 1
            new_paths.append(new_path)

    return new_paths


def transform(
        source: Path,
        destination: Path,
        batch_size: int,
        concurrency: int,
) -> List[Path]:
    logger.info(
        "Starting rebatching from {source} into {destination} "
        "with batch size {batch_size} and concurrency {concurrency}",
        source=source,
        destination=destination,
        batch_size=batch_size,
        concurrency=concurrency,
    )

    new_paths: List[Path] = []
    rebatch = partial(write_new_batches, destination, batch_size)
    with Pool(concurrency) as p:
        new_path_lists = p.map(rebatch, input_files(source))

    return [
        new_path
        for new_paths_list in new_path_lists
        for new_path in new_paths_list
    ]


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--in-directory",
        type=Path,
        required=True,
        help="Directory containing the query-only output files to be transformed",
    )
    parser.add_argument(
        "--out-directory",
        type=Path,
        required=True,
        help="Directory to write the transformed files",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=200,
        help="new batch size for transformed files, defaults to 200",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=os.cpu_count() - 1,
        help=f"Number of concurrent reads to run, defaults to {os.cpu_count() - 1}",
    )
    args = parser.parse_args()

    if not args.in_directory.is_dir():
        raise FileNotFoundError(f"Input directory {args.in_directory} not found")

    try:
        args.out_directory.mkdir(parents=True, exist_ok=False)
    except FileExistsError:
        raise FileExistsError(f"Output directory {args.out_directory} already exists")

    if not (0 < args.batch_size < 10000):
        raise ValueError(f"Batch size must be between 1 and 9999")

    new_files = transform(
        args.in_directory,
        args.out_directory,
        args.batch_size,
        args.concurrency,
    )
    for new_file in new_files:
        print(new_file)
