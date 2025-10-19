import datetime
import uuid
from typing import List

from loguru import logger
from pydantic import BaseModel, Field, model_validator, computed_field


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
        )
    )

    def create_window_boundaries(
            self,
            start_date: datetime.date,
            end_date: datetime.date,
    ) -> List[datetime.date]:
        """
        Generate date windows boundaries between start_date and end_date.
        Every window is at least the size of the time window of the object.
        Windows are right-aligned to end_date. Meaning that the first window
        may be smaller than the rest. Windows also run from right to left, starting
        with the given end_date, back to the start_date.
        """
        if start_date >= end_date:
            raise ValueError("start_date must be before end_date")

        if start_date < self.start_date:
            raise ValueError("start_date must be after query start_date")

        result: List[datetime.date] = []
        run_date = end_date
        while run_date >= start_date:
            result.append(max(start_date, run_date))
            run_date = run_date - self.time_window
        return result


class TimeWindow(BaseModel):
    start_date: datetime.date
    end_date: datetime.date

    @model_validator(mode="after")
    def check_dates(self):
        if self.start_date > self.end_date:
            raise ValueError("start_date must be before end_date")
        return self


class QueryExecutionSpecification(BaseModel):
    query: QueryDefinition
    start_date: datetime.date
    end_date: datetime.date

    @computed_field
    def windows(self) -> List[TimeWindow]:
        windows_boundaries = self.query.create_window_boundaries(
            start_date=self.start_date,
            end_date=self.end_date,
        )
        return [
            TimeWindow(
                start_date=windows_boundaries[i + 1],
                end_date=windows_boundaries[i],
            )
            for i in range(0, len(windows_boundaries) - 1)
        ]


class Post(BaseModel):
    source: str
    country_code: str
    marketplace: str
    content: str
    url: str
    author: str
    reach: int
    publication_timestamp: datetime.datetime
    raw_properties: dict


class QueryResults(BaseModel):
    query_spec: QueryExecutionSpecification
    posts: List[Post]


class QueryResultsBatch(QueryResults):
    query_config_file: str
    query_config_file_hash: str
    run_timestamp: datetime.datetime
    output_file: str
    nr_posts: int
    nr_batches: int
    batch_nr: int
