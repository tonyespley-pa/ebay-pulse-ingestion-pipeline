import random
import time
from bcr_api.bwproject import BWProject
from bcr_api.bwresources import BWGroups
import datetime
import os
import logging
from dotenv import load_dotenv
from pydantic import BaseModel, Field

from utils import filter_mentions, load_queries_from_file, save_to_csv, save_to_json

load_dotenv()

logger = logging.getLogger("bcr_api")
log_level = os.getenv('LOG_LEVEL', 'INFO').upper()
logger.setLevel(getattr(logging, log_level, logging.INFO))

SAMPLE_PERCENTAGE = 100
NUMBER_OF_DAYS = 10
END_DAY_OFFSET = 50
QUERY_START_DATE = '2023-10-16'  # query start date 30 days before mention start date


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

    groupname : str = Field(
        default = "ebay-insights-genie",
        description = "Name of the Brandwatch group"
    )

    def add_filters(self):
        if not self.queries:
            raise ValueError("Queries list is not set.")
        for query in self.queries:
            query.update(
                {
                    "samplePercentage": SAMPLE_PERCENTAGE,
                    "languages": ["en"], # list of languages, e.g., ["en", "de"] 
                    "startDate": QUERY_START_DATE, # must be YYYY-MM-DD
                }
            )
            query["booleanQuery"] += " NOT (site:twitter.com)"
        logger.info(f"Added filters to {len(self.queries)} queries: samplePercentage={SAMPLE_PERCENTAGE}, languages=['en'], excluding twitter.com")


    def upload_queries(self):
        if not self.queries:
            raise ValueError("Queries list is not set.")
        retry_count = 5
        success = False
        while retry_count > 0:
            try:
                logger.debug(f"Uploading {self.queries} queries to group '{self.groupname}'")
                self.groups.upload_queries_as_group(
                    group_name=self.groupname,
                    query_data_list=self.queries
                )
                logger.info(f"Created group '{self.groupname}' in Brandwatch")
                success = True
                break
            except Exception as e:
                logger.info(f"Error creating group: {e}. Retrying after 11m...")
                time.sleep(660)  # wait 11 minutes before retrying
                retry_count -= 1
        if not success:
            raise ValueError("Failed to upload queries after retries.")


    def extract_mentions(self, start_date: str, end_date: str):
        if not self.groupname:
            raise ValueError("Group name is not set.")
        retry_count = 5
        group_mentions = None
        while retry_count > 0:
            try:
                group_mentions = self.groups.get_mentions(
                    name=self.groupname,
                    startDate=start_date,
                    endDate=end_date
                )
                break
            except Exception as e:
                logger.info(f"Error extracting mentions: {e}. Retrying after 11m...")
                time.sleep(660)  # wait 11 minutes before retrying
                retry_count -= 1
        if group_mentions is None:
            raise ValueError("Failed to extract mentions after retries.")
        logger.info(f"Extracted {len(group_mentions)} mentions from Brandwatch")
        self.mentions = group_mentions


    def deep_delete_group(self):
        """Delete the group and all its associated queries."""
        if not self.groupname:
            raise ValueError("Group name is not set.")
        success = False
        retry_count = 5
        while retry_count > 0:
            try:
                self.groups.deep_delete(name=self.groupname)
                success = True
                break
            except Exception as e:
                logger.info(f"Error deleting group: {e}. Retrying after 11m...")
                time.sleep(660)  # wait 11 minutes before retrying
        if not success:
            raise ValueError("Failed to delete group after retries.")
        

# Main execution functions
def execute_brandwatch_pipeline(bw_manager: BWManager, start_date: str, end_date: str):
    """Execute the full Brandwatch pipeline from loading queries, extracting the mentions to deleting the group."""
    bw_manager.add_filters()

    # upload queries
    bw_manager.upload_queries() # 8 api calls
    wait_time = 25 + len(bw_manager.queries) * 5
    logger.info(f"Success. Waiting for {wait_time} seconds to ensure queries are processed...")
    time.sleep(wait_time)

    # new step: retrieve sample rate to check for downsampling in BW
    
    # extract mentions
    bw_manager.extract_mentions(start_date=start_date, end_date=end_date) # 7 api calls * number of pages
    
    # filter and save
    mentions = filter_mentions(mentions=bw_manager.mentions) 
    save_to_csv(mentions=mentions, filename=f"s_{SAMPLE_PERCENTAGE}_mentions_filtered.csv")
    save_to_json(mentions=mentions, filename=f"s_{SAMPLE_PERCENTAGE}_mentions_filtered.json")

    # delete
    bw_manager.deep_delete_group() # 8 api calls?
    logger.info(f"sleeping 30s after delete")
    time.sleep(30)


def download_mentions(bw_manager : BWManager, start_date: str, end_date: str):
    """Download mentions without uploading queries or deleting the group."""
    bw_manager.extract_mentions(start_date=start_date, end_date=end_date)
    mentions = filter_mentions(mentions=bw_manager.mentions)
    save_to_csv(mentions=mentions, filename=f"s_{SAMPLE_PERCENTAGE}_mentions_filtered.csv")
    save_to_json(mentions=mentions, filename=f"s_{SAMPLE_PERCENTAGE}_mentions_filtered.json")


def single_query_processing(query_number: int, start_date: str, end_date: str, query_list: list[dict]):
    if query_number >= len(query_list):
        raise ValueError(f"Query number {query_number} is out of range. Total queries: {len(query_list)}")
    query = query_list[query_number]

    logger.info(f"Processing single query '{query['name']}'"
            f" with sample percentage {SAMPLE_PERCENTAGE}%"
            f" from {start_date} to {end_date}")
    
    bw_manager = BWManager(
        project = bwproject,
        groups = groups,
        queries = [query],
        groupname=f"ebay-insights-genie-{random.randint(1000,9999)}"
    )

    execute_brandwatch_pipeline(bw_manager, start_date=start_date, end_date=end_date)


def batch_processing(batch_size : int, query_list: list[dict], start_date: str, end_date: str):
    query_batches = [query_list[i:i + batch_size] for i in range(0, len(query_list), batch_size)]
    logger.info(f"Total batches to process: {len(query_batches)}")

    for i, batch in enumerate(query_batches):
        logger.info(f"Processing batch {i + 1} with {len(batch)} queries"
                f" with sample percentage {SAMPLE_PERCENTAGE}%"
                f" from {start_date} to {end_date}")
        
        bw_manager = BWManager(
            project = bwproject,
            groups = groups,
            queries = batch,
            groupname=f"ebay-insights-genie-{datetime.date.today().isoformat()}-{i+1}"
        )

        execute_brandwatch_pipeline(bw_manager=bw_manager, start_date=start_date, end_date=end_date)



if __name__ == "__main__":
    bwproject=BWProject(token=os.getenv("BRANDWATCH_TOKEN"), project = os.getenv("BRANDWATCH_PROJECT"))
    groups=BWGroups(bwproject=bwproject)


    end_date = (datetime.date.today() - datetime.timedelta(days=END_DAY_OFFSET) + datetime.timedelta(days=1)).isoformat() + "T05:00:00" # sample end date tomorrow to account for other timezones
    start_date = (datetime.date.today() - datetime.timedelta(days=END_DAY_OFFSET + NUMBER_OF_DAYS)).isoformat() + "T05:00:00"

    query_list = load_queries_from_file("new_marketplace_queries.json")

    # pass query number as an input
    query_number = input("Enter query number to process (0-indexed): ")
    if not query_number.isdigit():
        raise ValueError("Please enter a valid integer for the query number.")
    query_number = int(query_number)
    single_query_processing(query_number=query_number, start_date=start_date, end_date=end_date, query_list=query_list)  # Change query_number to process different queries


    # OBS: WISH is at 24% sample rate due to ambiguous company name - currently cant be included...