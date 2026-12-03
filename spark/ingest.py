import glob
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_ROOT = os.environ.get("DATA_ROOT", "/data")
RAW = f"{DATA_ROOT}/raw"
OUT = f"{DATA_ROOT}/processed"

OTP_COLUMNS = {
    "Year": "int",
    "Quarter": "int",
    "Month": "int",
    "DayofMonth": "int",
    "DayOfWeek": "int",
    "FlightDate": "date",
    "Reporting_Airline": "string",
    "Flight_Number_Reporting_Airline": "string",
    "Origin": "string",
    "OriginCityName": "string",
    "OriginState": "string",
    "Dest": "string",
    "DestCityName": "string",
    "DestState": "string",
    "CRSDepTime": "int",
    "DepDelay": "double",
    "ArrDelay": "double",
    "ArrDel15": "double",
    "Cancelled": "double",
    "CancellationCode": "string",
    "Diverted": "double",
    "AirTime": "double",
    "Flights": "double",
    "Distance": "double",
    "CarrierDelay": "double",
    "WeatherDelay": "double",
    "NASDelay": "double",
    "SecurityDelay": "double",
    "LateAircraftDelay": "double",
}

T100_COLUMNS = {
    "YEAR": "int",
    "MONTH": "int",
    "UNIQUE_CARRIER": "string",
    "ORIGIN": "string",
    "DEST": "string",
    "DEPARTURES_PERFORMED": "double",
    "SEATS": "double",
    "PASSENGERS": "double",
    "DISTANCE": "double",
}

T100_ALIASES = {"DEPPERFORMED": "DEPARTURES_PERFORMED", "UNIQUECARRIER": "UNIQUE_CARRIER"}

AIRPORT_SCHEMA = (
    "id int, name string, city string, country string, iata string, icao string, "
    "lat double, lon double, altitude int, tz_offset string, dst string, tz string, "
    "type string, source string"
)


def require_columns(df, expected, label):
    missing = [column for column in expected if column not in df.columns]
    if missing:
        print(f"{label}: missing columns {missing}")
        print(f"{label}: found columns {df.columns}")
        sys.exit(1)


def cast_columns(df, columns):
    return df.select([F.col(name).cast(kind).alias(name) for name, kind in columns.items()])


def ingest_otp(spark):
    pattern = f"{RAW}/otp/*.csv"
    if not glob.glob(pattern):
        print(f"otp: no files matching {pattern}")
        sys.exit(1)
    raw = spark.read.option("header", True).csv(pattern)
    require_columns(raw, OTP_COLUMNS, "otp")
    df = cast_columns(raw, OTP_COLUMNS).filter(F.col("FlightDate").isNotNull())
    df.repartition("Year", "Month").write.mode("overwrite").partitionBy("Year", "Month").parquet(f"{OUT}/otp")
    return spark.read.parquet(f"{OUT}/otp")


def ingest_airports(spark):
    path = f"{RAW}/airports/airports.dat"
    if not os.path.exists(path):
        print(f"airports: {path} not found")
        sys.exit(1)
    df = (
        spark.read.schema(AIRPORT_SCHEMA)
        .option("quote", '"')
        .option("escape", '"')
        .option("nullValue", "\\N")
        .csv(path)
        .filter((F.col("type") == "airport") & (F.length("iata") == 3))
        .select("iata", "name", "city", "country", "lat", "lon", "tz")
        .dropDuplicates(["iata"])
    )
    df.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/airports")
    return spark.read.parquet(f"{OUT}/airports")


def ingest_t100(spark):
    pattern = f"{RAW}/t100/*.csv"
    if not glob.glob(pattern):
        print(f"t100: no files matching {pattern}, skipping")
        return None
    raw = spark.read.option("header", True).csv(pattern)
    raw = raw.toDF(*[T100_ALIASES.get(column.strip().upper(), column.strip().upper()) for column in raw.columns])
    columns = dict(T100_COLUMNS)
    if "CLASS" in raw.columns:
        columns["CLASS"] = "string"
    require_columns(raw, columns, "t100")
    df = cast_columns(raw, columns).filter(F.col("YEAR").isNotNull())
    df.repartition("YEAR", "MONTH").write.mode("overwrite").partitionBy("YEAR", "MONTH").parquet(f"{OUT}/t100")
    return spark.read.parquet(f"{OUT}/t100")


def main():
    spark = (
        SparkSession.builder.appName("ingest")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )

    airports = ingest_airports(spark)
    print("airports rows:", airports.count())

    otp = ingest_otp(spark)
    print("otp rows:", otp.count())
    otp.groupBy("Year", "Month").count().orderBy("Year", "Month").show(60, truncate=False)

    t100 = ingest_t100(spark)
    if t100 is not None:
        print("t100 rows:", t100.count())
        t100.groupBy("YEAR", "MONTH").count().orderBy("YEAR", "MONTH").show(60, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
