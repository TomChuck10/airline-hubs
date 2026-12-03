import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")
PROCESSED = f"{DATA_ROOT}/processed"
GOLD = f"{DATA_ROOT}/gold"


def otp_routes(otp):
    return (
        otp.filter(F.col("Origin") != F.col("Dest"))
        .groupBy(F.col("Origin").alias("origin"), F.col("Dest").alias("dest"))
        .agg(
            F.count("*").alias("otp_flights"),
            F.sum("Cancelled").alias("otp_cancelled"),
            F.sum("Diverted").alias("otp_diverted"),
            F.avg("DepDelay").alias("otp_avg_dep_delay"),
            F.avg("ArrDelay").alias("otp_avg_arr_delay"),
            F.avg("ArrDel15").alias("otp_delay15_rate"),
            F.avg("Distance").alias("otp_distance"),
            F.countDistinct("Reporting_Airline").alias("otp_carriers"),
        )
        .withColumn("otp_cancel_rate", F.col("otp_cancelled") / F.col("otp_flights"))
    )


def t100_routes(t100):
    df = t100.filter(F.col("ORIGIN") != F.col("DEST"))
    if "CLASS" in df.columns:
        df = df.filter(F.col("CLASS") == "F")
    df = df.filter(F.col("DEPARTURES_PERFORMED") > 0)
    return (
        df.groupBy(F.col("ORIGIN").alias("origin"), F.col("DEST").alias("dest"))
        .agg(
            F.sum("DEPARTURES_PERFORMED").alias("t100_departures"),
            F.sum("SEATS").alias("t100_seats"),
            F.sum("PASSENGERS").alias("t100_passengers"),
            F.max("DISTANCE").alias("t100_distance"),
            F.countDistinct("UNIQUE_CARRIER").alias("t100_carriers"),
        )
        .withColumn(
            "t100_load_factor",
            F.when(F.col("t100_seats") > 0, F.col("t100_passengers") / F.col("t100_seats")),
        )
    )


def build_routes(otp, t100):
    routes = otp_routes(otp).join(t100_routes(t100), ["origin", "dest"], "full_outer")
    return routes.select(
        "origin",
        "dest",
        F.coalesce("t100_distance", "otp_distance").alias("distance"),
        F.coalesce("t100_departures", "otp_flights").alias("flights"),
        F.coalesce("t100_seats", F.lit(0.0)).alias("seats"),
        F.coalesce("t100_passengers", F.lit(0.0)).alias("passengers"),
        "t100_load_factor",
        "t100_carriers",
        "otp_flights",
        "otp_cancelled",
        "otp_cancel_rate",
        "otp_diverted",
        "otp_avg_dep_delay",
        "otp_avg_arr_delay",
        "otp_delay15_rate",
        "otp_carriers",
        F.col("t100_departures").isNotNull().alias("has_t100"),
        F.col("otp_flights").isNotNull().alias("has_otp"),
    )


def build_airports(otp, routes, airports):
    out_side = routes.groupBy(F.col("origin").alias("iata")).agg(
        F.sum("flights").alias("out_flights"),
        F.sum("passengers").alias("out_passengers"),
        F.countDistinct("dest").alias("out_degree"),
    )
    in_side = routes.groupBy(F.col("dest").alias("iata")).agg(
        F.sum("flights").alias("in_flights"),
        F.sum("passengers").alias("in_passengers"),
        F.countDistinct("origin").alias("in_degree"),
    )
    pairs = routes.select("origin", "dest")
    neighbours = (
        pairs.union(pairs.select(F.col("dest").alias("origin"), F.col("origin").alias("dest")))
        .distinct()
        .groupBy(F.col("origin").alias("iata"))
        .agg(F.count("dest").alias("degree"))
    )
    delays = otp.groupBy(F.col("Origin").alias("iata")).agg(
        F.avg("DepDelay").alias("avg_dep_delay"),
        F.avg("Cancelled").alias("cancel_rate"),
    )
    nodes = (
        out_side.join(in_side, "iata", "full_outer")
        .join(neighbours, "iata", "full_outer")
        .join(delays, "iata", "left")
        .join(airports, "iata", "left")
        .na.fill(0, ["out_flights", "out_passengers", "out_degree", "in_flights", "in_passengers", "in_degree", "degree"])
    )
    return nodes.select(
        "iata",
        "name",
        "city",
        "country",
        "lat",
        "lon",
        "tz",
        "degree",
        "out_degree",
        "in_degree",
        (F.col("out_flights") + F.col("in_flights")).alias("total_flights"),
        (F.col("out_passengers") + F.col("in_passengers")).alias("total_passengers"),
        "out_flights",
        "in_flights",
        "out_passengers",
        "in_passengers",
        "avg_dep_delay",
        "cancel_rate",
    )


def main():
    spark = (
        SparkSession.builder.appName("build-gold")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )

    otp = spark.read.parquet(f"{PROCESSED}/otp")
    t100 = spark.read.parquet(f"{PROCESSED}/t100")
    airports = spark.read.parquet(f"{PROCESSED}/airports")

    routes = build_routes(otp, t100)
    routes.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/routes")
    routes = spark.read.parquet(f"{GOLD}/routes")

    nodes = build_airports(otp, routes, airports)
    nodes.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/airports")
    nodes = spark.read.parquet(f"{GOLD}/airports")

    print("routes:", routes.count())
    routes.agg(
        F.sum(F.col("has_t100").cast("int")).alias("with_t100"),
        F.sum(F.col("has_otp").cast("int")).alias("with_otp"),
        F.sum((F.col("has_t100") & F.col("has_otp")).cast("int")).alias("with_both"),
        F.sum("otp_flights").alias("otp_flights"),
        F.sum("flights").alias("flights_best"),
        F.sum("passengers").alias("passengers"),
    ).show(truncate=False)

    print("airports:", nodes.count(), "without coordinates:", nodes.filter(F.col("lat").isNull()).count())
    nodes.orderBy(F.desc("degree")).select(
        "iata", "city", "degree", "total_flights", "total_passengers", "avg_dep_delay", "cancel_rate"
    ).show(15, truncate=False)
    nodes.orderBy(F.desc("total_passengers")).select(
        "iata", "city", "degree", "total_flights", "total_passengers"
    ).show(15, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
