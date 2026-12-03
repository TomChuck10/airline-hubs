import itertools
import math
import os
import time

import numpy as np
import pandas as pd

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")
GOLD = f"{DATA_ROOT}/gold"
OUT = f"{GOLD}/phub"

NODE_COUNT = 80
P_VALUES = list(range(3, 11))
ALPHA = 0.6
ALPHA_SENSITIVITY = [0.4, 0.8]
DEMAND_MODELS = ["gravity", "observed"]
RESTARTS = 4
SEED = 42
EARTH_RADIUS_MILES = 3958.8
VALIDATION_NODES = 25
VALIDATION_P = [2, 3, 4]


def load_nodes():
    airports = pd.read_parquet(f"{GOLD}/airports")
    nodes = airports.dropna(subset=["lat", "lon"]).nlargest(NODE_COUNT, "total_passengers")
    return nodes.reset_index(drop=True)


def haversine_matrix(lat, lon):
    phi = np.radians(lat)
    lam = np.radians(lon)
    dphi = phi[:, None] - phi[None, :]
    dlam = lam[:, None] - lam[None, :]
    a = np.sin(dphi / 2) ** 2 + np.cos(phi)[:, None] * np.cos(phi)[None, :] * np.sin(dlam / 2) ** 2
    return 2 * EARTH_RADIUS_MILES * np.arcsin(np.sqrt(np.clip(a, 0.0, 1.0)))


def demand_matrix(model, nodes, routes):
    n = len(nodes)
    if model == "gravity":
        traffic = nodes["total_passengers"].to_numpy(dtype=float)
        w = np.outer(traffic, traffic)
    else:
        index = {code: i for i, code in enumerate(nodes["iata"])}
        w = np.zeros((n, n))
        pairs = routes[routes["origin"].isin(index) & routes["dest"].isin(index)]
        for row in pairs.itertuples(index=False):
            w[index[row.origin], index[row.dest]] += row.passengers
        w = w + w.T
    np.fill_diagonal(w, 0.0)
    return w / w.sum()


def hub_cost(distance, demand, hubs, alpha):
    to_hubs = distance[:, hubs]
    between = distance[np.ix_(hubs, hubs)]
    first = (to_hubs[:, :, None] + alpha * between[None, :, :]).min(axis=1)
    route = (first[:, :, None] + to_hubs.T[None, :, :]).min(axis=1)
    return float((demand * route).sum())


def greedy_start(distance, demand, alpha, p):
    hubs = []
    for _ in range(p):
        best_candidate = None
        best_value = math.inf
        for candidate in range(distance.shape[0]):
            if candidate in hubs:
                continue
            value = hub_cost(distance, demand, hubs + [candidate], alpha)
            if value < best_value:
                best_candidate, best_value = candidate, value
        hubs.append(best_candidate)
    return hubs


def swap_search(distance, demand, alpha, start):
    hubs = [int(h) for h in start]
    best = hub_cost(distance, demand, hubs, alpha)
    n = distance.shape[0]
    while True:
        move = None
        move_cost = best
        outside = [c for c in range(n) if c not in hubs]
        for position in range(len(hubs)):
            for candidate in outside:
                trial = hubs.copy()
                trial[position] = candidate
                value = hub_cost(distance, demand, trial, alpha)
                if value < move_cost - 1e-12:
                    move, move_cost = (position, candidate), value
        if move is None:
            return sorted(hubs), best
        hubs[move[0]] = move[1]
        best = move_cost


def optimise(distance, demand, alpha, p, rng):
    starts = [greedy_start(distance, demand, alpha, p)]
    for _ in range(RESTARTS - 1):
        starts.append(rng.choice(distance.shape[0], size=p, replace=False).tolist())
    results = [swap_search(distance, demand, alpha, start) for start in starts]
    return min(results, key=lambda item: item[1])


def validate(distance, demand, alpha, rng):
    size = VALIDATION_NODES
    d = distance[:size, :size]
    w = demand[:size, :size]
    w = w / w.sum()
    rows = []
    for p in VALIDATION_P:
        exhaustive = min(
            (hub_cost(d, w, list(combo), alpha), combo)
            for combo in itertools.combinations(range(size), p)
        )
        hubs, cost = optimise(d, w, alpha, p, rng)
        rows.append(
            {
                "p": p,
                "exhaustive_cost": exhaustive[0],
                "heuristic_cost": cost,
                "same_cost": abs(cost - exhaustive[0]) <= 1e-9 * exhaustive[0],
                "same_hubs": sorted(exhaustive[1]) == hubs,
            }
        )
    return pd.DataFrame(rows)


def main():
    started = time.time()
    nodes = load_nodes()
    routes = pd.read_parquet(f"{GOLD}/routes", columns=["origin", "dest", "passengers"])
    rank = pd.read_parquet(f"{GOLD}/hubs/hubs.parquet", columns=["iata", "hub_rank"]).set_index("iata")["hub_rank"]

    codes = nodes["iata"].tolist()
    real_order = sorted(range(len(codes)), key=lambda i: rank.get(codes[i], 10**6))
    distance = haversine_matrix(nodes["lat"].to_numpy(float), nodes["lon"].to_numpy(float))
    rng = np.random.default_rng(SEED)

    print(f"nodes: {len(codes)} (top by passengers, with coordinates), p = {P_VALUES[0]}..{P_VALUES[-1]}, alpha = {ALPHA}")
    check = validate(distance, demand_matrix("gravity", nodes, routes), ALPHA, rng)
    print(f"validation on the {VALIDATION_NODES} largest airports (heuristic vs exhaustive search):")
    print(check.round({"exhaustive_cost": 2, "heuristic_cost": 2}).to_string(index=False))

    configs = [(model, ALPHA) for model in DEMAND_MODELS] + [("gravity", a) for a in ALPHA_SENSITIVITY]
    results = []
    assignments = []
    for model, alpha in configs:
        demand = demand_matrix(model, nodes, routes)
        direct = float((demand * distance).sum())
        for p in P_VALUES:
            hubs, cost = optimise(distance, demand, alpha, p, rng)
            real = real_order[:p]
            real_cost = hub_cost(distance, demand, real, alpha)
            results.append(
                {
                    "demand": model,
                    "alpha": alpha,
                    "p": p,
                    "avg_cost": cost,
                    "cost_vs_direct": cost / direct,
                    "hubs": " ".join(codes[h] for h in hubs),
                    "real_hubs": " ".join(codes[h] for h in sorted(real)),
                    "real_avg_cost": real_cost,
                    "real_gap_pct": (real_cost / cost - 1) * 100,
                    "overlap": len(set(hubs) & set(real)),
                }
            )
            nearest = distance[:, hubs].argmin(axis=1)
            for i, code in enumerate(codes):
                hub = hubs[nearest[i]]
                assignments.append(
                    {
                        "demand": model,
                        "alpha": alpha,
                        "p": p,
                        "iata": code,
                        "is_hub": i in hubs,
                        "assigned_hub": codes[hub],
                        "distance_to_hub": float(distance[i, hub]),
                    }
                )
        print(f"done: demand={model}, alpha={alpha} ({time.time() - started:.0f}s)")

    table = pd.DataFrame(results)
    os.makedirs(OUT, exist_ok=True)
    table.to_csv(f"{OUT}/phub_results.csv", index=False)
    table.to_parquet(f"{OUT}/phub_results.parquet", index=False)
    pd.DataFrame(assignments).to_csv(f"{OUT}/phub_assignments.csv", index=False)
    pd.DataFrame(assignments).to_parquet(f"{OUT}/phub_assignments.parquet", index=False)

    shown = ["p", "avg_cost", "cost_vs_direct", "real_gap_pct", "overlap", "hubs"]
    for model, alpha in configs:
        part = table[(table["demand"] == model) & (table["alpha"] == alpha)]
        print(f"\ndemand={model}, alpha={alpha}")
        print(part[shown].round({"avg_cost": 1, "cost_vs_direct": 3, "real_gap_pct": 1}).to_string(index=False))


if __name__ == "__main__":
    main()
