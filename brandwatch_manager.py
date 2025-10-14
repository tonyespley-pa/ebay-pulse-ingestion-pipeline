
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

load_dotenv()

logger = logging.getLogger("bcr_api")
log_level = os.getenv('LOG_LEVEL', 'INFO').upper()
logger.setLevel(getattr(logging, log_level, logging.INFO))

GROUP_NAME = "insights-genie"
NUMBER_OF_DAYS = 2
END_DATE = (datetime.date.today() + datetime.timedelta(days=1)).isoformat() + "T05:00:00" # sample end date tomorrow to account for other timezones
START_DATE = (datetime.date.today() - datetime.timedelta(days=NUMBER_OF_DAYS)).isoformat() + "T05:00:00"
QUERY_LIST_START = 0
NUMBER_OF_QUERIES = 7
EXCEL_FILE_PATH = "downloads/excel/"
JSON_FILE_PATH = "downloads/json/"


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
                    "samplePercentage": 50,
                    "languages": ["en"]
                }
            )

    def upload_queries(self):
        if not self.queries:
            raise ValueError("Queries list is not set.")
        self.groups.upload_queries_as_group(
            group_name=GROUP_NAME,
            query_data_list=self.queries
        )

    def extract_mentions(self):
        group_mentions = self.groups.get_mentions(
            name=GROUP_NAME,
            startDate=START_DATE,
            endDate=END_DATE
        )
        self.mentions = group_mentions

    def save_to_json(self, filename: str = "mentions.json"):
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = JSON_FILE_PATH + timestamp + "_" + filename
        if not os.path.exists(filename):
            os.makedirs(os.path.dirname(filename), exist_ok=True)
        with open(filename, "w") as f:
            json.dump(self.mentions, f, indent=4)
        print(f"Saved {len(self.mentions)} mentions to {filename}")

    def save_to_csv(self, filename: str = "mentions.csv"):
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = EXCEL_FILE_PATH + timestamp + "_" + filename
        if not os.path.exists(filename):
            os.makedirs(os.path.dirname(filename), exist_ok=True)
        df = pd.DataFrame(self.mentions)
        df.to_csv(filename, index=False)
        print(f"Saved {len(self.mentions)} mentions to {filename}")

    def filter_mentions(self):
        cols_to_keep = [
            "author",
            "contentSourceName",
            "countryCode",
            "date",
            "fullText",
            "queryName",
            "reachEstimate", # in the UI it is "Reach (new)"
            "title",
            "url",
        ]
        filtered_mentions = []
        for mention in self.mentions:
            filtered_mention = {col: mention.get(col, None) for col in cols_to_keep}
            filtered_mentions.append(filtered_mention)
        self.mentions = filtered_mentions

    def deep_delete_group(self):
        """Delete the group and all its associated queries."""
        self.groups.deep_delete(name=GROUP_NAME)


# Helper functions for main execution flow

def load_query_list(self, query_list_start: int, number_of_queries: int):
    with open("query_list.json", "r") as f:
        query_list = json.load(f)
        self.queries = query_list[query_list_start:query_list_start + number_of_queries]


def execute_brandwatch_pipeline(bw_manager : BWManager,query_list_start: int = QUERY_LIST_START, number_of_queries: int = NUMBER_OF_QUERIES):
    """Execute the full Brandwatch pipeline from loading queries, extracting the mentions to deleting the group."""
    bw_manager.add_filters()
    bw_manager.upload_queries()
    bw_manager.extract_mentions()
    bw_manager.filter_mentions()
    bw_manager.save_to_csv()
    bw_manager.save_to_json()
    bw_manager.deep_delete_group()

def download_mentions(bw_manager : BWManager):
    bw_manager.extract_mentions()
    bw_manager.save_to_csv(filename="mentions.csv")
    bw_manager.save_to_json(filename="mentions.json")
    bw_manager.filter_mentions()
    bw_manager.save_to_csv(filename="mentions_filtered.csv")
    bw_manager.save_to_json(filename="mentions_filtered.json")

if __name__ == "__main__":
    bwproject=BWProject(token=os.getenv("BRANDWATCH_TOKEN"), project = os.getenv("BRANDWATCH_PROJECT"))
    groups=BWGroups(bwproject=bwproject)



    with open("query_list.json", "r") as f:
            query_list = json.load(f)
    print(f"Total queries in the list: {len(query_list)}")

    batch_size = 7
    query_batches = [query_list[i:i + batch_size] for i in range(0, len(query_list), batch_size)]

    for batch in query_batches:
        print(f"Processing batch of {len(batch)} queries")
        bw_manager = BWManager(
            project = bwproject,
            groups = groups,
            queries = batch
        )
        try:
            execute_brandwatch_pipeline(bw_manager)
        except Exception as e:
            print(f"Error occurred: {e}")
            print("Waiting for 1800 seconds (30min) before retrying...")
            time.sleep(1800)
            try:
                execute_brandwatch_pipeline(bw_manager)
            except Exception as e:
                print(f"Second attempt failed: {e}")
                print("Skipping this batch and moving to the next one.")

    # execute_brandwatch_pipeline(bw_manager)

    # download_mentions(bw_manager)