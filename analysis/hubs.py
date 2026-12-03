import os

import networkx as nx
import pandas as pd

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")
GOLD = f"{DATA_ROOT}/gold"
PROCESSED = f"{DATA_ROOT}/processed"
OUT = f"{GOLD}/hubs"

MIN_FLIGHTS = 52
SENSITIVITY_THRESHOLDS = [1, 12, 52, 365]
HUB_COUNT = 30
MAJOR_CARRIERS = ["AA", "DL", "UA", "WN", "AS", "B6", "NK", "F9"]
CARRIER_HUB_SHARE = 0.05
SCORE_METRICS = ["degree", "strength_flights", "pagerank", "betweenness"]
SIZE_CLASSES = [(0.01, "large"), (0.0025, "medium"), (0.0005, "small")]


def load_inputs():
    routes = pd.read_parquet(f"{GOLD}/routes")
    airports = pd.read_parquet(f"{GOLD}/airports")
    return routes, airports


def build_graphs(routes, min_flights):
    edges = routes[routes["flights"] >= min_flights]
    directed = nx.DiGraph()
    for row in edges.itertuples(index=False):
        directed.add_edge(
            row.origin,
            row.dest,
            flights=float(row.flights),
            passengers=float(row.passengers),
        )
    undirected = nx.Graph()
    for u, v, data in directed.edges(data=True):
        if undirected.has_edge(u, v):
            undirected[u][v]["flights"] += data["flights"]
        else:
            undirected.add_edge(u, v, flights=data["flights"])
    for _, _, data in undirected.edges(data=True):
        data["inv"] = 1.0 / data["flights"]
    return directed, undirected


def size_class(share):
    for threshold, label in SIZE_CLASSES:
        if share >= threshold:
            return label
    return "nonhub"


def compute_metrics(routes, min_flights):
    directed, undirected = build_graphs(routes, min_flights)
    metrics = pd.DataFrame(index=pd.Index(list(directed.nodes), name="iata"))
    metrics["degree"] = pd.Series(dict(undirected.degree()))
    metrics["out_degree"] = pd.Series(dict(directed.out_degree()))
    metrics["in_degree"] = pd.Series(dict(directed.in_degree()))
    metrics["strength_flights"] = pd.Series(dict(directed.out_degree(weight="flights"))) + pd.Series(
        dict(directed.in_degree(weight="flights"))
    )
    metrics["strength_passengers"] = pd.Series(dict(directed.out_degree(weight="passengers"))) + pd.Series(
        dict(directed.in_degree(weight="passengers"))
    )
    metrics["pagerank"] = pd.Series(nx.pagerank(directed, alpha=0.85, weight="flights"))
    metrics["betweenness"] = pd.Series(nx.betweenness_centrality(undirected))
    metrics["betweenness_weighted"] = pd.Series(nx.betweenness_centrality(undirected, weight="inv"))
    metrics["traffic_share"] = metrics["strength_passengers"] / metrics["strength_passengers"].sum()
    metrics["size_class"] = metrics["traffic_share"].map(size_class)
    metrics["hub_score"] = metrics[SCORE_METRICS].rank(pct=True).mean(axis=1)
    metrics["hub_rank"] = metrics["hub_score"].rank(ascending=False, method="first").astype(int)
    return metrics


def reference_hubs():
    t100 = pd.read_parquet(f"{PROCESSED}/t100")
    mask = (
        (t100["ORIGIN"] != t100["DEST"])
        & (t100["DEPARTURES_PERFORMED"] > 0)
        & (t100["UNIQUE_CARRIER"].isin(MAJOR_CARRIERS))
    )
    if "CLASS" in t100.columns:
        mask &= t100["CLASS"] == "F"
    by_airport = (
        t100[mask]
        .groupby(["UNIQUE_CARRIER", "ORIGIN"], as_index=False)["DEPARTURES_PERFORMED"]
        .sum()
    )
    totals = by_airport.groupby("UNIQUE_CARRIER")["DEPARTURES_PERFORMED"].transform("sum")
    by_airport["share"] = by_airport["DEPARTURES_PERFORMED"] / totals
    hubs = by_airport[by_airport["share"] >= CARRIER_HUB_SHARE]
    return hubs.groupby("ORIGIN")["UNIQUE_CARRIER"].apply(lambda s: ",".join(sorted(s)))


def sensitivity(routes, default_metrics):
    base_top = set(default_metrics.sort_values("hub_rank").index[:HUB_COUNT])
    rows = []
    for threshold in SENSITIVITY_THRESHOLDS:
        metrics = default_metrics if threshold == MIN_FLIGHTS else compute_metrics(routes, threshold)
        ordered = metrics.sort_values("hub_rank")
        common = metrics.index.intersection(default_metrics.index)
        rows.append(
            {
                "min_flights": threshold,
                "airports": len(metrics),
                "routes": int((routes["flights"] >= threshold).sum()),
                "top_overlap": len(base_top & set(ordered.index[:HUB_COUNT])),
                "spearman": metrics.loc[common, "hub_score"].corr(
                    default_metrics.loc[common, "hub_score"], method="spearman"
                ),
                "top10": " ".join(ordered.index[:10]),
            }
        )
    return pd.DataFrame(rows)


def main():
    routes, airports = load_inputs()
    metrics = compute_metrics(routes, MIN_FLIGHTS)
    metrics["is_hub"] = metrics["hub_rank"] <= HUB_COUNT

    reference = reference_hubs()
    metrics["ref_carriers"] = reference.reindex(metrics.index)
    metrics["ref_hub"] = metrics["ref_carriers"].notna()

    info = airports[["iata", "name", "city", "country", "lat", "lon"]].set_index("iata")
    metrics = metrics.join(info).reset_index().sort_values("hub_rank")

    os.makedirs(OUT, exist_ok=True)
    metrics.to_parquet(f"{OUT}/hubs.parquet", index=False)
    metrics.to_csv(f"{OUT}/hubs.csv", index=False)

    detected = set(metrics.loc[metrics["is_hub"], "iata"])
    expected = set(reference.index)
    hits = detected & expected
    print(f"graph: {len(metrics)} airports, {int((routes['flights'] >= MIN_FLIGHTS).sum())} directed routes (>= {MIN_FLIGHTS} flights)")
    print(f"reference hubs (>= {CARRIER_HUB_SHARE:.0%} of a major carrier's departures): {len(expected)}")
    print(f"detected hubs (top {HUB_COUNT} by hub_score): {len(detected)}, of which reference: {len(hits)}")
    print(f"precision: {len(hits) / max(len(detected), 1):.2f}, recall: {len(hits) / max(len(expected), 1):.2f}")
    print("reference hubs not detected:", sorted(expected - detected))
    print("detected, not reference:", sorted(detected - expected))

    columns = [
        "hub_rank",
        "iata",
        "city",
        "degree",
        "strength_flights",
        "pagerank",
        "betweenness",
        "traffic_share",
        "size_class",
        "ref_carriers",
    ]
    shown = metrics[columns].head(25).round({"pagerank": 4, "betweenness": 4, "traffic_share": 4})
    print(shown.to_string(index=False))

    table = sensitivity(routes, metrics.set_index("iata"))
    table.to_csv(f"{OUT}/sensitivity.csv", index=False)
    print(table.round({"spearman": 3}).to_string(index=False))


if __name__ == "__main__":
    main()
