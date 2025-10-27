from random import choices
from typing import List

from models import GPUServer


def pick(servers: List[GPUServer]) -> GPUServer:
    """
    Pick a random server, weighted towards their capacity
    """
    weights = [server.nr_gpus for server in servers]
    return choices(servers, weights=weights, k=1)[0]
