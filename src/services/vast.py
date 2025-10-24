from typing import Dict, List, Any

import requests

from settings import settings


def get_offers() -> List[Dict[str, Any]]:
    filters = {
        "q": {
            "rentable": {
              "eq": True
            },
            "gpu_name": {
              "in": ["RTX 4090", "RTX 5090"],
            },
            "num_gpus": {
              "gte": 4
            },
        }
    }
    response = requests.put(
        url="https://console.vast.ai/api/v0/search/asks",
        json=filters,
    )
    response.raise_for_status()
    return response.json()["offers"]


def create_instance(offer_id: int) -> int:
    """
    Start a new instance on the given offer_id. Returns the id of the new instance.
    Throws an exception if the request fails.
    """
    command = {
        "image": "registry.stopstaringatme.org/insights-genie/vllm-template:2-dynamic-nr-of-gpus",
        "disk": 128,
        "extra_env": {
            "VLLM_MODEL": settings.VLLM_MODEL,
            "VLLM_ARGS": settings.VLLM_ARGS,
            "HF_TOKEN": settings.HF_TOKEN,
        },
        "runtype": "ssh",
        # "onstart": "pip install -r requirements.txt",
        # "label": "training-job-1",
        "image_login": f"-u vastai -p {settings.GITLAB_DEPLOY_TOKEN} registry.stopstaringatme.org",
        # "price": 0.4,
        "target_state": "running",
        "cancel_unavail": True,
        # "vm": false,
        "client_id": "me",
        "apikey_id": f"{settings.VASTAI_API_TOKEN}",
    }
    response = requests.put(
        url=f"https://console.vast.ai/api/v0/asks/{offer_id}/",
        json=command,
        headers={
            "Authorization": f"Bearer {settings.VASTAI_API_TOKEN}",
        }
    )
    response.raise_for_status()

    result = response.json()
    if not result.get("success", False):
        raise ValueError(result)

    return result["new_contract"]


def get_status(instance_id: int) -> Dict[str, Any]:
    """
    Returns the status fields of a given instance.
    """
    response = requests.get(
        url=f"https://console.vast.ai/api/v0/instances/{instance_id}/",
        headers={
            "Authorization": f"Bearer {settings.VASTAI_API_TOKEN}",
        }
    )
    response.raise_for_status()
    return response.json()["instances"]
