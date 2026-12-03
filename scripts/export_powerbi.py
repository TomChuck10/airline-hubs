import glob
import os
import re

import numpy as np
import pandas as pd

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")
GOLD = f"{DATA_ROOT}/gold"
PROCESSED = f"{DATA_ROOT}/processed"
BENCHMARK = f"{DATA_ROOT}/benchmark"
OUT = f"{DATA_ROOT}/powerbi"

GRAPH_MIN_FLIGHTS = 52
MAJOR_CARRIERS = ["AA", "DL", "UA", "WN", "AS", "B6", "NK", "F9"]

CARRIER_NAMES = {
    "9E": "Endeavor Air",
    "AA": "American Airlines",
    "AS": "Alaska Airlines",
    "B6": "JetBlue Airways",
    "C5": "CommuteAir",
    "CP": "Compass Airlines",
    "DL": "Delta Air Lines",
    "F9": "Frontier Airlines",
    "G4": "Allegiant Air",
    "G7": "GoJet Airlines",
    "HA": "Hawaiian Airlines",
    "MQ": "Envoy Air",
    "MX": "Breeze Airways",
    "NK": "Spirit Airlines",
    "OH": "PSA Airlines",
    "OO": "SkyWest Airlines",
    "PT": "Piedmont Airlines",
    "QX": "Horizon Air",
    "SY": "Sun Country Airlines",
    "UA": "United Airlines",
    "WN": "Southwest Airlines",
    "XP": "Avelo Airlines",
    "YV": "Mesa Airlines",
    "YX": "Republic Airways",
    "ZW": "Air Wisconsin",
}

SIZE_LABELS = {
    "large": "Duży (>=1% ruchu)",
    "medium": "Średni (0,25-1%)",
    "small": "Mały (0,05-0,25%)",
    "nonhub": "Pozostałe (<0,05%)",
}
SIZE_ORDER = {"large": 1, "medium": 2, "small": 3, "nonhub": 4}

DELAY_CAUSES = [
    ("CarrierDelay", "carrier_delay", "Przewoźnik"),
    ("WeatherDelay", "weather_delay", "Pogoda"),
    ("NASDelay", "nas_delay", "System lotniczy (NAS)"),
    ("SecurityDelay", "security_delay", "Bezpieczeństwo"),
    ("LateAircraftDelay", "late_aircraft_delay", "Opóźniony samolot"),
]

DEMAND_LABELS = {"gravity": "Popyt grawitacyjny", "observed": "Popyt z danych T-100"}

MONTH_NAMES = ["sty", "lut", "mar", "kwi", "maj", "cze", "lip", "sie", "wrz", "paź", "lis", "gru"]


def save(df, name):
    os.makedirs(OUT, exist_ok=True)
    frame = df.copy()
    for column in frame.columns:
        if frame[column].dtype == bool:
            frame[column] = frame[column].astype("int8")
        elif pd.api.types.is_float_dtype(frame[column]):
            frame[column] = frame[column].round(6)
    frame.to_parquet(f"{OUT}/{name}.parquet", index=False)
    frame.to_csv(f"{OUT}/{name}.csv", index=False, encoding="utf-8-sig")
    print(f"{name}: {len(frame)} rows, {len(frame.columns)} columns")
    return df


def build_airports():
    airports = pd.read_parquet(f"{GOLD}/airports")
    hubs = pd.read_parquet(f"{GOLD}/hubs/hubs.parquet")
    base = airports[
        [
            "iata",
            "name",
            "city",
            "country",
            "lat",
            "lon",
            "degree",
            "total_flights",
            "total_passengers",
            "avg_dep_delay",
            "cancel_rate",
        ]
    ].rename(columns={"degree": "degree_all"})
    metrics = hubs[
        [
            "iata",
            "degree",
            "out_degree",
            "in_degree",
            "strength_flights",
            "strength_passengers",
            "pagerank",
            "betweenness",
            "betweenness_weighted",
            "traffic_share",
            "size_class",
            "hub_score",
            "hub_rank",
            "is_hub",
            "ref_carriers",
            "ref_hub",
        ]
    ]
    merged = base.merge(metrics, on="iata", how="left")
    merged["in_graph"] = merged["hub_rank"].notna()
    merged["is_hub"] = merged["is_hub"].eq(True)
    merged["ref_hub"] = merged["ref_hub"].eq(True)
    merged["ref_carriers"] = merged["ref_carriers"].fillna("")
    merged["hub_rank"] = merged["hub_rank"].astype("Int64")
    hub_count = int(merged["is_hub"].sum())
    merged["hub_label"] = np.where(merged["is_hub"], f"Hub (top {hub_count})", "Pozostałe")
    merged["hub_class"] = np.select(
        [
            merged["is_hub"] & merged["ref_hub"],
            merged["is_hub"],
            merged["ref_hub"],
        ],
        [
            "Wykryty i referencyjny",
            "Wykryty, nie referencyjny",
            "Referencyjny, nie wykryty",
        ],
        default="Pozostałe",
    )
    merged["size_label"] = merged["size_class"].map(SIZE_LABELS).fillna("Poza grafem")
    merged["size_order"] = merged["size_class"].map(SIZE_ORDER).fillna(5).astype(int)
    merged["airport_label"] = np.where(
        merged["city"].notna(), merged["iata"] + " (" + merged["city"].fillna("") + ")", merged["iata"]
    )
    return merged


def build_routes(airports):
    routes = pd.read_parquet(f"{GOLD}/routes")
    routes["in_graph"] = routes["flights"] >= GRAPH_MIN_FLIGHTS
    routes["route"] = routes["origin"] + "-" + routes["dest"]
    city = airports.set_index("iata")["city"]
    routes["origin_city"] = routes["origin"].map(city)
    routes["dest_city"] = routes["dest"].map(city)
    return routes


def aggregate_file(path):
    year = int(re.search(r"Year=(\d+)", path).group(1))
    month = int(re.search(r"Month=(\d+)", path).group(1))
    columns = [
        "Reporting_Airline",
        "Origin",
        "DepDelay",
        "ArrDelay",
        "ArrDel15",
        "Cancelled",
        "Diverted",
    ] + [source for source, _, _ in DELAY_CAUSES]
    frame = pd.read_parquet(path, columns=columns)
    causes = {target: (source, "sum") for source, target, _ in DELAY_CAUSES}
    result = (
        frame.groupby(["Reporting_Airline", "Origin"], observed=True)
        .agg(
            flights=("Cancelled", "size"),
            cancelled=("Cancelled", "sum"),
            diverted=("Diverted", "sum"),
            dep_delay_sum=("DepDelay", "sum"),
            dep_delay_n=("DepDelay", "count"),
            arr_delay_sum=("ArrDelay", "sum"),
            arr_delay_n=("ArrDelay", "count"),
            arr_del15=("ArrDel15", "sum"),
            **causes,
        )
        .reset_index()
        .rename(columns={"Reporting_Airline": "carrier", "Origin": "iata"})
    )
    result["year"] = year
    result["month"] = month
    return result


def build_otp():
    files = sorted(glob.glob(f"{PROCESSED}/otp/**/*.parquet", recursive=True))
    if not files:
        raise SystemExit(f"no parquet files under {PROCESSED}/otp")
    parts = [aggregate_file(path) for path in files]
    key = ["year", "month", "carrier", "iata"]
    combined = pd.concat(parts, ignore_index=True).groupby(key, as_index=False).sum()
    count_columns = ["flights", "cancelled", "diverted", "dep_delay_n", "arr_delay_n", "arr_del15"]
    for column in count_columns:
        combined[column] = combined[column].fillna(0).round().astype("int64")
    combined["year_month"] = combined["year"].astype(str) + "-" + combined["month"].astype(str).str.zfill(2)
    return combined


def build_months(otp):
    months = otp[["year_month", "year", "month"]].drop_duplicates().sort_values("year_month")
    months["month_label"] = months["month"].map(lambda m: MONTH_NAMES[m - 1]) + " " + months["year"].astype(str)
    return months.reset_index(drop=True)


def build_causes(otp):
    labels = {target: label for _, target, label in DELAY_CAUSES}
    long = otp.melt(
        id_vars=["year_month", "carrier", "iata"],
        value_vars=list(labels),
        var_name="cause_code",
        value_name="minutes",
    )
    long = long[long["minutes"] > 0].copy()
    long["cause"] = long["cause_code"].map(labels)
    return long[["year_month", "carrier", "iata", "cause", "minutes"]]


def build_carriers(otp):
    codes = sorted(otp["carrier"].unique())
    names = [CARRIER_NAMES.get(code, code) for code in codes]
    return pd.DataFrame(
        {
            "carrier": codes,
            "carrier_name": names,
            "carrier_label": [f"{code} - {name}" for code, name in zip(codes, names)],
            "is_major": [code in MAJOR_CARRIERS for code in codes],
        }
    )


def scenario_key(frame):
    return frame["demand"] + "|" + frame["alpha"].astype(str) + "|" + frame["p"].astype(str)


def build_phub(airports):
    results = pd.read_parquet(f"{GOLD}/phub/phub_results.parquet")
    assignments = pd.read_parquet(f"{GOLD}/phub/phub_assignments.parquet")
    results["scenario"] = scenario_key(results)
    assignments["scenario"] = scenario_key(assignments)
    results["demand_label"] = results["demand"].map(DEMAND_LABELS)
    results["scenario_label"] = (
        results["demand_label"] + ", alfa=" + results["alpha"].astype(str) + ", p=" + results["p"].astype(str)
    )
    results["real_gap_ratio"] = results["real_gap_pct"] / 100.0

    info = airports.set_index("iata")[["city", "lat", "lon", "airport_label"]]
    assignments["city"] = assignments["iata"].map(info["city"])
    assignments["lat"] = assignments["iata"].map(info["lat"])
    assignments["lon"] = assignments["iata"].map(info["lon"])
    assignments["hub_city"] = assignments["assigned_hub"].map(info["city"])
    assignments["assigned_hub_label"] = assignments["assigned_hub"].map(info["airport_label"])
    assignments["role"] = np.where(assignments["is_hub"], "Hub", "Węzeł obsługiwany")

    rows = []
    for row in results.itertuples(index=False):
        optimal = set(row.hubs.split())
        real = set(row.real_hubs.split())
        for code in sorted(optimal | real):
            if code in optimal and code in real:
                kind = "Optymalny i rzeczywisty"
            elif code in optimal:
                kind = "Tylko optymalny"
            else:
                kind = "Tylko rzeczywisty"
            rows.append({"scenario": row.scenario, "iata": code, "hub_type": kind})
    hubs = pd.DataFrame(rows)
    hubs["city"] = hubs["iata"].map(info["city"])
    hubs["lat"] = hubs["iata"].map(info["lat"])
    hubs["lon"] = hubs["iata"].map(info["lon"])
    hubs["airport_label"] = hubs["iata"].map(info["airport_label"])

    if set(results["scenario"]) != set(assignments["scenario"]):
        raise SystemExit("scenario keys differ between phub results and assignments")
    return results, assignments, hubs


def build_benchmark():
    summary = pd.read_csv(f"{BENCHMARK}/benchmark_summary.csv")
    runs = pd.read_csv(f"{BENCHMARK}/benchmark_results.csv")
    spark = summary[summary["engine"] == "spark"].copy()
    base_cores = spark["cores"].min()
    spark["speedup_ideal"] = spark["cores"] / base_cores
    spark["config"] = spark["cores"].map(
        lambda cores: f"Spark: {cores} {'rdzenie' if cores in (2, 3, 4) else 'rdzeni'}"
    )
    spark["config_order"] = spark["cores"]
    pandas_runs = runs[runs["engine"] == "pandas"]
    frames = [spark]
    if len(pandas_runs):
        frames.append(
            pd.DataFrame(
                [
                    {
                        "engine": "pandas",
                        "cores": 1,
                        "seconds": float(pandas_runs["seconds"].median()),
                        "workers": 0,
                        "speedup": np.nan,
                        "efficiency": np.nan,
                        "vs_pandas": 1.0,
                        "speedup_ideal": np.nan,
                        "config": "pandas: 1 proces",
                        "config_order": 0,
                    }
                ]
            )
        )
    benchmark = pd.concat(frames, ignore_index=True).sort_values("config_order")
    return benchmark, runs


def control_values(airports, routes, otp):
    graph = airports[airports["in_graph"]]
    print("--- control values ---")
    print(f"airports (all): {len(airports)}")
    print(f"airports in graph: {len(graph)}")
    print(f"hubs flagged: {int(airports['is_hub'].sum())}")
    print(f"reference hubs in graph: {int((airports['ref_hub'] & airports['in_graph']).sum())}")
    tp = int((airports["hub_class"] == "Wykryty i referencyjny").sum())
    print(f"detected and reference: {tp}")
    print(f"routes (all): {len(routes)}")
    print(f"routes in graph: {int(routes['in_graph'].sum())}")
    print(f"flights, sum over routes: {routes['flights'].sum():.0f}")
    print(f"passengers, sum over routes: {routes['passengers'].sum():.0f}")
    print(f"OTP flights: {otp['flights'].sum()}")
    print(f"OTP cancelled: {otp['cancelled'].sum()}")
    print(f"OTP cancel rate: {otp['cancelled'].sum() / otp['flights'].sum():.4%}")
    print(f"OTP avg dep delay: {otp['dep_delay_sum'].sum() / otp['dep_delay_n'].sum():.2f}")
    print(f"OTP avg arr delay: {otp['arr_delay_sum'].sum() / otp['arr_delay_n'].sum():.2f}")
    print(f"OTP months: {otp['year_month'].nunique()}, carriers: {otp['carrier'].nunique()}")
    unmapped = sorted(set(otp["carrier"]) - set(CARRIER_NAMES))
    print(f"carriers without a name: {unmapped}")
    print(f"OTP airports not in airports table: {sorted(set(otp['iata']) - set(airports['iata']))[:10]}")


def main():
    airports = save(build_airports(), "airports")
    routes = save(build_routes(airports), "routes")
    otp = save(build_otp(), "otp_monthly")
    save(build_months(otp), "months")
    save(build_causes(otp), "delay_causes")
    save(build_carriers(otp), "carriers")
    results, assignments, phub_hubs = build_phub(airports)
    save(results, "phub_results")
    save(assignments, "phub_assignments")
    save(phub_hubs, "phub_hubs")
    benchmark, runs = build_benchmark()
    save(benchmark, "benchmark")
    save(runs, "benchmark_runs")
    save(pd.read_csv(f"{GOLD}/hubs/sensitivity.csv"), "sensitivity")
    control_values(airports, routes, otp)


if __name__ == "__main__":
    main()
