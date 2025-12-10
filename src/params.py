import argparse
import datetime
from pathlib import Path
from typing import Literal, Sequence, Tuple, Optional

import pytimeparse
from pydantic import BaseModel, Field


DataBasesLiteral = Literal["clickhouse", "weaviate", "google_bucket_tagged", "google_bucket_raw"]

class ProgramParameters(BaseModel):
    query_only: bool = Field(description="only download the queries")
    tag_ingest_only: bool = Field(description="only tag and ingest downloaded queries")
    ingest_only: bool = Field(description="only ingest downloaded queries")
    ingestion_database: Optional[set[DataBasesLiteral]] = Field(
        default=None, 
        description="database to use for ingestion: 'clickhouse', 'weaviate' or 'both'."
    )
    from_date: datetime.datetime = Field(description="start date of the query")
    to_date: datetime.datetime = Field(description="end date of the query")
    query_definition_path: Optional[Path] = Field(description="path to query definitions")
    output_path: Path = Field(description="output path")
    input_path: Path = Field(description="input path")


def parse_params(args: Sequence[str]) -> ProgramParameters:
    """Parse and validate command-line arguments."""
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
        "--query-only",
        action="store_true",
        help="Indicates to only run the query part, not tagging and ingesting",
    )

    parser.add_argument(
        "--tag-ingest-only",
        action="store_true",
        help="Indicates to only run the tagging and ingestion part, not query",
    )

    parser.add_argument(
        "--ingest-only",
        action="store_true",
        help="Indicates to only run the ingestion part, not query or tagging",
    )

    parser.add_argument(
        "--ingestion-database",
        action="append",
        default=None,
        help="Database to use for ingestion: 'clickhouse', 'weaviate', 'google_bucket_tagged',"
        " 'google_bucket_raw', for multiple databases specify each separately.",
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

    parser.add_argument(
        "--output",
        dest='output_path',
        type=Path,
        default=Path("./output"),
        help="Output path. Defaults to 'output'",
    )

    parser.add_argument(
        "--input",
        dest='input_path',
        type=Path,
        default=Path("./input"),
        help="Input path for tag and ingest only jobs. Defaults to 'input'",
    )

    parser.add_argument(
        "--query-definition",
        dest='query_definition_path',
        type=Path,
        default=None,
        help="Path to a query definition file.",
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

    mode_flags = [
        parsed_args.query_only,
        parsed_args.tag_ingest_only,
        parsed_args.ingest_only
    ]
    if sum(mode_flags) > 1:
        parser.error(
            "Only one of --query_only, --tag_ingest_only, or --ingest_only can be specified"
        )

    if not any([parsed_args.tag_ingest_only, parsed_args.ingest_only]) and not parsed_args.query_definition_path:
        parser.error("Need to specify path to query definition file using --query-definition")

    if parsed_args.ingest_only:
        if not parsed_args.ingestion_database:
            parser.error("Need to specify ingestion database using --ingestion-database")

        if set(parsed_args.ingestion_database) - {'clickhouse', 'weaviate', 'google_bucket_tagged', 'google_bucket_raw'}:
            parser.error(
                f"Invalid value for --ingestion-database. Allowed values are 'clickhouse',"
                f" 'weaviate', 'google_bucket_tagged', and 'google_bucket_raw'. Your input was: {parsed_args.ingestion_database}."
            )

        if not parsed_args.input_path:
            parser.error(f"Input path is required for ingestion only mode")

    return ProgramParameters(
        query_only=parsed_args.query_only,
        tag_ingest_only=parsed_args.tag_ingest_only,
        ingest_only=parsed_args.ingest_only,
        ingestion_database=set(parsed_args.ingestion_database) if parsed_args.ingestion_database else None,
        from_date=from_date,
        to_date=to_date,
        query_definition_path=parsed_args.query_definition_path,
        output_path=parsed_args.output_path,
        input_path=parsed_args.input_path,
    )
