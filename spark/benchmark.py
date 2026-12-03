import argparse
import csv
import glob
import os
import time

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")
RAW_PATTERN = f"{DATA_ROOT}/raw/otp/*.csv"
RESULTS = f"{DATA_ROOT}/benchmark/benchmark_results.csv"
COLUMNS = ["Origin", "Dest", "Reporting_Airline", "DepDelay", "ArrDelay", "Cancelled"]
GROUP = ["Origin", "Dest", "Reporting_Airline"]


def run_spark(reps, files):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName("benchmark")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    def build():
        raw = spark.read.option("header", True).csv(files).select(*COLUMNS)
        return raw.groupBy(*GROUP).agg(
            F.count("*").alias("flights"),
            F.avg(F.col("DepDelay").cast("double")).alias("avg_dep_delay"),
            F.avg(F.col("ArrDelay").cast("double")).alias("avg_arr_delay"),
            F.sum(F.col("Cancelled").cast("double")).alias("cancelled"),
        )

    seconds = []
    for _ in range(reps):
        started = time.perf_counter()
        build().write.format("noop").mode("overwrite").save()
        seconds.append(time.perf_counter() - started)
    rows = build().count()
    spark.stop()
    return seconds, rows


def run_pandas(reps, files):
    import pandas as pd

    seconds = []
    rows = 0
    for _ in range(reps):
        started = time.perf_counter()
        frames = [pd.read_csv(path, usecols=COLUMNS) for path in files]
        data = pd.concat(frames, ignore_index=True)
        result = data.groupby(GROUP).agg(
            flights=("Origin", "size"),
            avg_dep_delay=("DepDelay", "mean"),
            avg_arr_delay=("ArrDelay", "mean"),
            cancelled=("Cancelled", "sum"),
        )
        rows = len(result)
        seconds.append(time.perf_counter() - started)
    return seconds, rows


def record(engine, cores, seconds, rows):
    os.makedirs(os.path.dirname(RESULTS), exist_ok=True)
    is_new = not os.path.exists(RESULTS)
    with open(RESULTS, "a", newline="") as handle:
        writer = csv.writer(handle)
        if is_new:
            writer.writerow(["engine", "cores", "rep", "seconds", "rows"])
        for rep, value in enumerate(seconds, 1):
            writer.writerow([engine, cores, rep, round(value, 2), rows])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["spark", "pandas"], default="spark")
    parser.add_argument("--cores", type=int, default=0)
    parser.add_argument("--reps", type=int, default=2)
    parser.add_argument("--no-record", action="store_true")
    args = parser.parse_args()

    files = sorted(glob.glob(RAW_PATTERN))
    if not files:
        raise SystemExit(f"no files matching {RAW_PATTERN}")

    runner = run_spark if args.engine == "spark" else run_pandas
    seconds, rows = runner(args.reps, files)
    print(f"{args.engine} cores={args.cores} files={len(files)} rows_out={rows} seconds={[round(s, 1) for s in seconds]}")
    if not args.no_record:
        record(args.engine, args.cores, seconds, rows)


if __name__ == "__main__":
    main()
