import datetime
import json
import os
import pandas as pd

EXCEL_FILE_PATH = "downloads/excel/"
JSON_FILE_PATH = "downloads/json/"

def save_to_json(mentions : list[dict], filename: str = "mentions.json"):
    if not mentions:
        raise ValueError("No mentions to save.")

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = JSON_FILE_PATH + timestamp + "_" + filename
    if not os.path.exists(filename):
        os.makedirs(os.path.dirname(filename), exist_ok=True)

    with open(filename, "w") as f:
        json.dump(mentions, f, indent=4)
    print(f"Saved {len(mentions)} mentions to {filename}")


def save_to_csv(mentions : list[dict], filename: str = "mentions.csv"):
    if not mentions:
        raise ValueError("No mentions to save.")

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = EXCEL_FILE_PATH + timestamp + "_" + filename
    if not os.path.exists(filename):
        os.makedirs(os.path.dirname(filename), exist_ok=True)

    # convert to dataframe
    df = pd.DataFrame(mentions)
    df.columns = map_cols(df.columns)
    df = join_cols(df)

    df['reach'] = pd.to_numeric(df['reach'], errors='coerce').fillna(0).astype(int)
    
    df.to_csv(filename, index=False)
    print(f"Saved {len(mentions)} mentions to {filename}")


def filter_mentions(mentions : list[dict]) -> list[dict]:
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
    for mention in mentions:
        filtered_mention = {col: mention.get(col, None) for col in cols_to_keep}
        filtered_mentions.append(filtered_mention)
    return filtered_mentions

def map_cols(cols) -> list:
    mapping = {
        'author': 'author',
        'contentSourceName': 'source', 
        'countryCode': 'country_code',
        'date': 'publication_timestamp',
        'fullText': 'content',
        'queryName': 'marketplace',
        'reachEstimate': 'reach',
        'title': 'title',
        'url': 'url',
    }
    return [mapping.get(col, col) for col in cols]

def join_cols(df : pd.DataFrame) -> pd.DataFrame:
    """Join title and content columns"""
    if 'title' in df.columns and 'content' in df.columns:
        df['content'] = "Title of post:\n " + df['title'].fillna('') + "\n\n\nContent of post:\n" + df['content'].fillna('')
        df.drop(columns=['title'], inplace=True)
    
    return df

def load_queries_from_file(filename: str) -> list[dict]:
    """Load queries from a JSON file."""
    with open(filename, "r") as f:
        queries = json.load(f)
    print(f"Loaded {len(queries)} queries from {filename}")
    return queries