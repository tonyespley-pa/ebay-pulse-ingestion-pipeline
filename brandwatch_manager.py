
import json
import time
import pandas as pd
from bcr_api.bwproject import BWProject
from bcr_api.bwresources import BWGroups
import datetime
import os
import logging
from dotenv import load_dotenv
from pydantic import BaseModel, Field

from utils import filter_mentions, save_to_csv, save_to_json

load_dotenv()

logger = logging.getLogger("bcr_api")
log_level = os.getenv('LOG_LEVEL', 'INFO').upper()
logger.setLevel(getattr(logging, log_level, logging.INFO))

GROUP_NAME = "insights-genie"
SAMPLE_PERCENTAGE = 100
NUMBER_OF_DAYS = 100
END_DATE = (datetime.date.today() + datetime.timedelta(days=1)).isoformat() + "T05:00:00" # sample end date tomorrow to account for other timezones
START_DATE = (datetime.date.today() - datetime.timedelta(days=NUMBER_OF_DAYS)).isoformat() + "T05:00:00"


# INFO: There is bug in the bwresources.py where the validate_query_search is using language instead of languages
# fix by commenting out the validation in bwresources.py line 506-509

class BWManager(BaseModel):
    model_config = {"arbitrary_types_allowed": True}

    project: BWProject = Field(
        default_factory=BWProject,
        description="Brandwatch Project instance"
    )

    groups : BWGroups = Field(
        default_factory=BWGroups,
        description="Brandwatch Groups instance"
    )

    queries : list[dict] = Field(
        default = [],
        description="List of queries"
    )

    mentions: list[dict] = Field(
        default=[],
        description="List of mentions"
    )

    def add_filters(self):
        if not self.queries:
            raise ValueError("Queries list is not set.")
        for query in self.queries:
            query.update(
                {
                    "samplePercentage": SAMPLE_PERCENTAGE,
                    "languages": ["en"]
                }
            )
            query["booleanQuery"] += " NOT (site:twitter.com)"
        print(f"Added filters to {len(self.queries)} queries: samplePercentage={SAMPLE_PERCENTAGE}, languages=['en'], excluding twitter.com")

    def upload_queries(self):
        if not self.queries:
            raise ValueError("Queries list is not set.")
        self.groups.upload_queries_as_group(
            group_name=GROUP_NAME,
            query_data_list=self.queries
        )
        wait_time = 30 + len(self.queries) * 2
        print(f"Waiting for {wait_time} seconds to ensure queries are processed...")
        time.sleep(wait_time)

    def extract_mentions(self):
        group_mentions = self.groups.get_mentions(
            name=GROUP_NAME,
            startDate=START_DATE,
            endDate=END_DATE
        )
        print(f"Extracted {len(group_mentions)} mentions from Brandwatch")
        self.mentions = group_mentions

    def deep_delete_group(self):
        """Delete the group and all its associated queries."""
        self.groups.deep_delete(name=GROUP_NAME)


# Helper functions for main execution flow

# Main execution functions
def execute_brandwatch_pipeline(bw_manager : BWManager):
    """Execute the full Brandwatch pipeline from loading queries, extracting the mentions to deleting the group."""
    bw_manager.add_filters()
    bw_manager.upload_queries() # 8 api calls
    bw_manager.extract_mentions() # 7 api calls * number of pages
    mentions = filter_mentions(mentions=bw_manager.mentions) 
    save_to_csv(mentions=mentions, filename="mentions_filtered.csv")
    save_to_json(mentions=mentions, filename="mentions_filtered.json")
    bw_manager.deep_delete_group() # 8 api calls?

def download_mentions(bw_manager : BWManager):
    """Download mentions without uploading queries or deleting the group."""
    bw_manager.extract_mentions()
    mentions = filter_mentions(mentions=bw_manager.mentions)
    save_to_csv(mentions=mentions, filename="mentions_filtered.csv")
    save_to_json(mentions=mentions, filename="mentions_filtered.json")

def single_query_processing(query_number : int = 0):
    with open("new_marketplace_queries.json", "r") as f:
        query_list = json.load(f)
    print(f"Total queries in the list: {len(query_list)}")
    if query_number >= len(query_list):
        raise ValueError(f"Query number {query_number} is out of range. Total queries: {len(query_list)}")
    query = query_list[query_number]

    print(f"Processing single query '{query['name']}'"
            f" with sample percentage {SAMPLE_PERCENTAGE}%"
            f" from {START_DATE} to {END_DATE}")
    
    bw_manager = BWManager(
        project = bwproject,
        groups = groups,
        queries = [query]
    )

    execute_brandwatch_pipeline(bw_manager)

def batch_processing(batch_size : int = 1, total_batches : int = 1):
    with open("new_marketplace_queries.json", "r") as f:
        query_list = json.load(f)
    print(f"Total queries in the list: {len(query_list)}")

    query_batches = [query_list[i:i + batch_size] for i in range(0, len(query_list), batch_size)]
    query_batches = query_batches[:total_batches]
    print(f"Total batches to process: {len(query_batches)}")

    for batch in query_batches:
        print(f"Processing batch of {len(batch)} queries"
                f" with sample percentage {SAMPLE_PERCENTAGE}%"
                f" from {START_DATE} to {END_DATE}")
        print(f"batch: {batch}")
        bw_manager = BWManager(
            project = bwproject,
            groups = groups,
            queries = batch
        )

        # Execute with retry logic
        try:
            execute_brandwatch_pipeline(bw_manager)
        except Exception as e:
            print(f"Error occurred: {e}")
            print("Waiting for 660 seconds (11min) before retrying...")
            time.sleep(660)
            try:
                execute_brandwatch_pipeline(bw_manager)
            except Exception as e:
                print(f"Second attempt failed: {e}")
                print("Skipping this batch and moving to the next one.")


if __name__ == "__main__":
    bwproject=BWProject(token=os.getenv("BRANDWATCH_TOKEN"), project = os.getenv("BRANDWATCH_PROJECT"))
    groups=BWGroups(bwproject=bwproject)

    single_query_processing(query_number=0)


    # download_mentions(bw_manager)