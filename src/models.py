import datetime
import uuid
from typing import List

from loguru import logger
from pydantic import BaseModel, Field, model_validator


class QueryDefinition(BaseModel):
    name: str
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

    def generate_date_windows(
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
        if start_date > end_date:
            raise ValueError("start_date must be before end_date")

        if start_date < self.start_date:
            raise ValueError("start_date must be after query start_date")

        result: List[datetime.date] = []
        run_date = end_date
        while run_date > start_date:
            logger.debug(run_date.isoformat())
            result.append(run_date)
            run_date = max(start_date, run_date - self.time_window)
        return result

class QueryExecutionSpecification(BaseModel):
    query: QueryDefinition
    start_date: datetime.date
    end_date: datetime.date

    @model_validator(mode="after")
    def check_dates(self):
        if self.start_date > self.end_date:
            raise ValueError("start_date must be before end_date")
        return self


class Post(BaseModel):
    query_exec: QueryExecutionSpecification
    source: str
    country_code: str
    marketplace: str
    content: str
    url: str
    author: str
    reach: int
    publication_timestamp: datetime.datetime
    raw_properties: dict
