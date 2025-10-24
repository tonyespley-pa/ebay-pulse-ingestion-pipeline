import datetime
import uuid
from typing import List, Dict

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
    languages: List[str] = Field(default=["en"])
    start_date: datetime.date = Field(
        default_factory=lambda: (
            datetime.date.today() - datetime.timedelta(days=365)
        )  # noqa: E501
    )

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

    @model_validator(mode='before')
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



class QueryResultsBatch(BaseModel):
    query_config_file_hash: str
    run_timestamp: datetime.datetime
    query_definition: QueryDefinition
    output_file: str
    batch_nr: int
    nr_posts: int
    posts: List[Post]
