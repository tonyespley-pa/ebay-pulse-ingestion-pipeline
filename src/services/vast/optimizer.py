from loguru import logger
from typing import List

from ortools.linear_solver import pywraplp

from models import GPUServerOffer


def select_optimal_offers(
        offers: List[GPUServerOffer],
        target_gpus: int
) -> List[GPUServerOffer]:
    """
    Select offers to get exactly target_gpus GPUs while optimizing:
    - Lowest price per GPU
    - Highest reliability
    - CPU/GPU ratio close to 2
    - Highest RAM per CPU
    """
    logger.info(
        "Starting optimization to find best mix of {target_gpus} GPUs "
        "out of {nr_offers} offers.",
        target_gpus=target_gpus,
        nr_offers=len(offers),
    )

    solver = pywraplp.Solver.CreateSolver('SCIP')
    if not solver:
        logger.error("Specified solver seems not available")
        raise Exception("Solver not available")

    # Decision variables: whether to select each offer
    x = [solver.BoolVar(f'offer_{i}') for i in range(len(offers))]

    # CONSTRAINT: Exactly target_gpus GPUs
    solver.Add(
        sum(x[i] * offers[i].nr_gpus for i in range(len(offers))) == target_gpus
    )

    # OBJECTIVE: Multi-objective optimization with weights
    # Normalize and weight each objective

    # 1. Minimize price per GPU
    total_price = sum(x[i] * offers[i].price_per_hour for i in range(len(offers)))
    total_gpus = sum(x[i] * offers[i].nr_gpus for i in range(len(offers)))

    # 2. Maximize reliability (minimize negative reliability)
    total_reliability = sum(x[i] * offers[i].reliability * offers[i].nr_gpus
                            for i in range(len(offers)))

    # 3. Penalize deviation from 2 CPUs per GPU
    cpu_gpu_penalty = sum(x[i] * abs(offers[i].nr_cpus - 2 * offers[i].nr_gpus)
                          for i in range(len(offers)))

    # 4. Maximize RAM per CPU (minimize negative)
    total_ram_per_cpu = sum(x[i] * (offers[i].ram / offers[i].nr_cpus) * offers[i].nr_gpus
                            for i in range(len(offers)))

    # Normalize and combine objectives with weights
    # You can adjust these weights based on importance
    price_weight = 100.0  # Higher = more important
    reliability_weight = 50.0
    cpu_ratio_weight = 20.0
    ram_weight = 10.0

    # Normalize by estimating typical ranges
    avg_price = sum(o.price_per_hour / o.nr_gpus for o in offers) / len(offers)

    objective = (
            price_weight * (total_price / target_gpus) / avg_price -
            reliability_weight * (total_reliability / target_gpus) -
            cpu_ratio_weight * cpu_gpu_penalty / target_gpus +
            ram_weight * (total_ram_per_cpu / target_gpus) / 100.0
    )

    solver.Minimize(objective)

    # Solve
    status = solver.Solve()

    if status not in {pywraplp.Solver.OPTIMAL, pywraplp.Solver.FEASIBLE}:
        logger.error(
            "Could not find optimal solution for {target_gpus} GPUs!",
            target_gpus=target_gpus,
        )
        raise ValueError("Failed to get optimal offers")

    selected_offers = [offers[i] for i in range(len(offers)) if x[i].solution_value() > 0.5]

    total_cost = sum(o.price_per_hour for o in selected_offers)
    total_gpus_selected = sum(o.nr_gpus for o in selected_offers)
    avg_reliability = sum(
        o.reliability * o.nr_gpus for o in selected_offers) / total_gpus_selected
    total_cpus = sum(o.nr_cpus for o in selected_offers)
    avg_cpu_per_gpu = total_cpus / total_gpus_selected
    total_ram = sum(o.ram for o in selected_offers)

    logger.info(
        "Found {optimizer_status} solution; "
        "total cost: {total_cost}, "
        "nr_machines: {nr_machines}, "
        "nr_gpus: {nr_gpus}, "
        "avg reliability: {avg_reliability}, "
        "total CPUs: {total_cpus}, "
        "avg CPU per GPU: {avg_cpu_per_gpu}, "
        "total RAM: {total_ram}, ",
        optimizer_status="optimal" if status == pywraplp.Solver.OPTIMAL else "feasible",
        total_cost=total_cost,
        nr_machines=len(selected_offers),
        nr_gpus=total_gpus_selected,
        avg_reliability=avg_reliability,
        total_cpus=total_cpus,
        avg_cpu_per_gpu=avg_cpu_per_gpu,
        total_ram=total_ram,
    )
    return selected_offers
