import time
import requests
import json
from loguru import logger
from prefect import task

from models import Post

from genie_flow_invoker.doc_proc import ChunkedDocument


# 	2. When a write is done -> handover to an instance of the annotation agent that isnt busy (willem to help) 
# 		a. Send it the post_batch
# 		b. Wait for tagging to finish 
# Grab the result
@task 
def read_posts(filename) -> list[Post]:
    logger.info("Reading posts from {filename}", filename=filename)
    with open(filename) as f:
        posts_data = json.load(f)
    cleaned_posts = [
        {k: v for k, v in post.items() if k != "raw_properties"}
        for post in posts_data
    ]
    return [Post(**post) for post in cleaned_posts]


@task 
def tag_posts(tagged_posts: list[Post], tagging_host) -> list[ChunkedDocument]:
    # create new batch with selected fields

    logger.info(
        "tagging {nr_posts} posts",
        nr_posts=len(cleaned_post_batch),
    )

    # TODO: hand over to annotation agent that isnt busy
        # test_dialogue 

    return annotations


def run_tagging_agent(post_batch: list[Post], tagging_host: str = 'http://127.0.0.1:8000') -> list[Post]:

    base_url = tagging_host + "/v1/ai/classification-agent"
    # 1. Start a session
    response = requests.get(f"{base_url}/start_session")
    session_id = response.json()["session_id"]

    # 2. Prepare event_input
    event_input = {
        "file_path": "exploration/input_files/your_file.csv",
        "start_row": 0,
        "stop_row": 10
    }

    # 3. Send input_event
    payload = {
        "session_id": session_id,
        "event": "input_event",
        "event_input": json.dumps(event_input)
    }
    response = requests.post(f"{BASE_URL}/event", json=payload)
    print(response.json())


def run_agent():
    while True:
        next_actions = api_response.get("next_actions", [])
        if api_response.get("error"):
            logger.error("==="
            f"{api_response['error']}"
            "===")
            break

        if api_response.get("response"):
            logger.debug(f"\n---{api_response['response']}")

        if not next_actions:
            logger.info("No next actions. Finished test_dialogue.")
            break

        event = _create_event(next_actions)
        if event.get("event") == "poll":
            POLL_COUNTER += 1
            if POLL_COUNTER > MAX_POLL_COUNT:
                logger.error("Polling timed out")
                break
        else: 
            POLL_COUNTER = 0
        response = requests.post(f"{BASE_URL}/event", json=event)
        try:
            response.raise_for_status()
        except requests.exceptions.HTTPError as e:
            logger.error(f"HTTP error occurred: {e}")
            break
        try:
            api_response = response.json()
        except requests.exceptions.JSONDecodeError as e:
            logger.error(f"Failed to decode JSON from response: {e}")
            api_response = {"error": "Failed to decode JSON from response", "next_actions": [], "response": None}


def _create_event(next_actions: list[str]):
    if "input_event" in next_actions:
        return dict(
            session_id=session_id,
            event="input_event",
            event_input=json.dumps(input_posts), # TODO
        )

    elif "poll" in next_actions:
        time.sleep(1)
        logger.debug(".", end="", flush=True)
        return dict(
            session_id=session_id,
            event="poll",
            event_input="",
        )

    elif "advance" in next_actions:
        return dict(
            session_id=session_id,
            event="advance",
            event_input="",
        )
    else:
        global api_response
        if api_response is None:
            api_response = {}
        if "ai_extraction" in (api_response.get("next_actions") or []):
            logger.error("You have sent an ai_extraction event to the front end, this can happen if you transition from an advance event to something else than an ai_extraction event. " \
            "This is the payload without identifiable next actions", api_response)
