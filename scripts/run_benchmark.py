import argparse
import os
import subprocess

import pandas as pd

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")
RESULTS = f"{DATA_ROOT}/benchmark/benchmark_results.csv"
SPARK_SUBMIT = os.environ.get("SPARK_SUBMIT", "/opt/spark/bin/spark-submit")
JOB = os.environ.get("BENCHMARK_JOB", "/opt/jobs/benchmark.py")
CORES_PER_WORKER = 2
WORKERS = [1, 2, 3]


def run(command):
    print("+", " ".join(command), flush=True)
    subprocess.run(command, check=True)


def spark_run(cores, reps, record):
    command = [SPARK_SUBMIT, "--conf", f"spark.cores.max={cores}", JOB, "--engine", "spark", "--cores", str(cores), "--reps", str(reps)]
    if not record:
        command.append("--no-record")
    run(command)


def steady_state(data):
    spark = data[data["engine"] == "spark"]
    if spark["rep"].max() > 1:
        spark = spark[spark["rep"] > 1]
    return pd.concat([spark, data[data["engine"] != "spark"]])


def summarise():
    data = steady_state(pd.read_csv(RESULTS))
    table = data.groupby(["engine", "cores"], as_index=False)["seconds"].median()
    spark = table[table["engine"] == "spark"].sort_values("cores").copy()
    base = spark["seconds"].iloc[0]
    base_cores = spark["cores"].iloc[0]
    spark["workers"] = spark["cores"] // CORES_PER_WORKER
    spark["speedup"] = base / spark["seconds"]
    spark["efficiency"] = spark["speedup"] / (spark["cores"] / base_cores)
    pandas_rows = table[table["engine"] == "pandas"]
    if len(pandas_rows):
        spark["vs_pandas"] = pandas_rows["seconds"].iloc[0] / spark["seconds"]
    print()
    print(spark[[c for c in ["workers", "cores", "seconds", "speedup", "efficiency", "vs_pandas"] if c in spark]].round(2).to_string(index=False))
    if len(pandas_rows):
        print(f"pandas (1 process): {pandas_rows['seconds'].iloc[0]:.1f} s")
    spark.to_csv(f"{DATA_ROOT}/benchmark/benchmark_summary.csv", index=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--skip-pandas", action="store_true")
    parser.add_argument("--append", action="store_true")
    args = parser.parse_args()

    if os.path.exists(RESULTS) and not args.append:
        os.remove(RESULTS)

    spark_run(CORES_PER_WORKER * WORKERS[-1], 1, False)
    for workers in WORKERS:
        spark_run(CORES_PER_WORKER * workers, args.reps, True)
    if not args.skip_pandas:
        run(["python3", JOB, "--engine", "pandas", "--cores", "1", "--reps", "1"])
    summarise()


if __name__ == "__main__":
    main()
