import socket
import time

from pyspark.sql import SparkSession

ITERATIONS = 40
PAUSE_SECONDS = 5
N = 50_000_000
PARTITIONS = 12

spark = SparkSession.builder.appName("ha-demo").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("WARN")
print("master url:", sc.master, flush=True)

for i in range(1, ITERATIONS + 1):
    started = time.time()
    total = spark.range(0, N, numPartitions=PARTITIONS).selectExpr("sum(id % 11) as s").collect()[0]["s"]
    hosts = sorted(
        set(
            sc.parallelize(range(PARTITIONS), PARTITIONS)
            .map(lambda _: socket.gethostname())
            .collect()
        )
    )
    print(
        f"[{time.strftime('%H:%M:%S')}] iteration {i}/{ITERATIONS}: sum={total}, executors={hosts}, took {time.time() - started:.1f}s",
        flush=True,
    )
    time.sleep(PAUSE_SECONDS)

spark.stop()
