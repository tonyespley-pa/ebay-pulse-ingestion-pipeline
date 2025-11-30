import datetime
import hashlib
import re
import uuid
from ipaddress import IPv4Address
from pathlib import Path
from typing import List, Dict, Optional, Literal

from genie_flow_invoker.doc_proc import ChunkedDocument
from loguru import logger
from prefect.futures import PrefectFuture
from pydantic import BaseModel, Field, model_validator, computed_field


POST_ID_NAMESPACE = uuid.UUID("f3cd8b6a-b0a5-11f0-8e82-5307aa4807d1")


class TimeWindow(BaseModel):
    start_date: datetime.date
    end_date: datetime.date

    @model_validator(mode="after")
    def check_dates(self):
        if self.start_date > self.end_date:
            raise ValueError("start_date must be before end_date")
        return self

    def __add__(self, other):
        return TimeWindow(
            start_date=min(self.start_date, other.start_date),
            end_date=max(self.end_date, other.end_date),
        )


class QueryDefinition(BaseModel):
    marketplace: str
    query: str
    time_window: datetime.timedelta = Field(
        default_factory=lambda: datetime.timedelta(days=1),
        ge=datetime.timedelta(seconds=1),
    )
    sample_percentage: int = Field(default=100)
    languages: List[str] = Field(default=["en", "de"])
    start_date: datetime.date = Field(
        default_factory=lambda: (
            datetime.date.today() - datetime.timedelta(days=365)
        )  # noqa: E501
    )
    content_sources: List[str] = Field(
        default=[
            "news",
            "qq",
            "youtube",
            # "facebook",  # "group": "REQUIRE_SETUP",
            "bluesky",
            "instagram_public",
            "tumblr",
            # "instagram",  # "group": "REQUIRE_SETUP",
            "blog",
            "forum",
            "facebook_public",
            "review",
            "reddit",
        ]
    )

    @computed_field
    @property
    def unique_query_name(self) -> str:
        marketplace_safe = re.sub(r"[^A-Za-z0-9]+", "_", self.marketplace)
        query_hash = hashlib.md5(
            (self.query + ",".join(self.content_sources)).encode("utf-8")
        ).hexdigest()
        return marketplace_safe + "-" + query_hash

    def create_time_windows(
        self,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> List[TimeWindow]:
        """
        Generate date windows boundaries between start_date and end_date.
        Every window is at least the size of the time window of the object.
        Windows are right-aligned to end_date. Meaning that the first window
        may be smaller than the rest. Windows also run from right to left,
        starting with the given end_date, back to the start_date.
        """
        if start_date >= end_date:
            raise ValueError("start_date must be before end_date")

        if start_date < self.start_date:
            raise ValueError("start_date must be after query start_date")

        boundaries: List[datetime.date] = []
        run_date = end_date
        while run_date >= start_date:
            boundaries.append(max(start_date, run_date))
            run_date = run_date - self.time_window
        return [
            TimeWindow(
                start_date=boundaries[i + 1],
                end_date=boundaries[i],
            )
            for i in range(0, len(boundaries) - 1)
        ]


class Post(BaseModel):
    post_id: uuid.UUID = Field(default=...)
    source: str
    country_code: str
    marketplace: str
    content: str
    url: str
    author: str
    reach: int
    publication_timestamp: datetime.datetime
    domain: str
    raw_properties: dict

    @model_validator(mode="before")
    @classmethod
    def _create_post_id(cls, data: Dict):
        if isinstance(data, dict) and "post_id" not in data:
            data["post_id"] = uuid.uuid5(
                POST_ID_NAMESPACE,
                f"{data['content']}-"
                f"{data['publication_timestamp']}-"
                f"{data['marketplace']}",
            )
        return data


ProductCategoryLiteral = Literal[
    "luxury_watches",
    "luxury_jewelry",
    "luxury_handbags",
    "collectible_sneakers",
    "beauty_products",
    "preloved_fashion",
    "collectible_card_games",
    "sports_trading_cards",
    "comic_books",
    "collectible_toys",
    "numismatic_coins",
    "refurbished_electronics",
    "pre_owned_vehicles",
    "vehicle_parts_accessories",
    "streetwear",
    "unknown",
]
SentimentLiteral = Literal["unrelated", "negative", "neutral", "positive"]
AuthorLiteral = Literal["other", "buyer", "seller"]


class PostWithTags(Post):
    product_category: ProductCategoryLiteral
    sentiment_overall: SentimentLiteral
    sentiment_trust: SentimentLiteral
    sentiment_usability: SentimentLiteral
    sentiment_transparency: SentimentLiteral
    sentiment_value: SentimentLiteral
    sentiment_connection: SentimentLiteral
    author_role: AuthorLiteral


class AbstractResultsBatch(BaseModel):
    query_config_file_hash: str
    run_timestamp: datetime.datetime
    query_definition: QueryDefinition
    output_file: str
    batch_nr: int
    nr_posts: int


class QueryResultsBatch(AbstractResultsBatch):
    posts: List[Post]


class TaggingResultsBatch(AbstractResultsBatch):
    chunked_documents: List[ChunkedDocument]


class AbstractInsertSummary(BaseModel):
    source_file: Path | str
    duration_seconds: float


class DatabaseInsertSummary(AbstractInsertSummary):
    nr_rows: int
    summary: Optional[dict] = None

class BucketStorageSummary(AbstractInsertSummary):
    size: int
    bucket: str
    blob: str


class IngestionSummary(BaseModel):
    tagged_file: Path
    clickhouse_summary: Optional[DatabaseInsertSummary]
    weaviate_summary: Optional[DatabaseInsertSummary]
    google_tagged_bucket_summary: Optional[BucketStorageSummary]
    google_raw_bucket_summary: Optional[BucketStorageSummary]


class GPUServerOffer(BaseModel):
    offer_id: int
    gpu_name: str
    nr_gpus: int
    vram_per_gpu: int
    nr_cpus: int
    ram: int
    reliability: float
    price_per_hour: float


class GPUServer(GPUServerOffer):
    instance_id: int
    active_since: datetime.datetime
    latest_status: str
    latest_status_message: str = Field(default="")
    public_ipaddr: Optional[IPv4Address] = Field(default=None)
    public_ports: Optional[Dict[int, int]] = Field(default=None)

    @computed_field
    @property
    def server_name(self) -> str:
        return f"server_{self.instance_id}"

    def get_url_for_port(self, internal_port: int) -> str:
        if internal_port not in self.public_ports.keys():
            logger.error(
                "Instance {instance_id} does not publish internal port {internal_port}",
                instance_id=self.instance_id,
                internal_port=internal_port,
            )
            raise ValueError("Unknown internal port")
        return f"http://{self.public_ipaddr}:{self.public_ports[internal_port]}/"


class GPUCluster(BaseModel):
    embedding_servers: List[GPUServer]
    embedding_weights: Dict[str, int]
    tagging_servers: List[GPUServer]
    tagging_weights: Dict[str, int]
