import socket

from pyspark.sql import SparkSession

N = 200_000_000
PARTITIONS = 12

spark = SparkSession.builder.appName("smoke-test").getOrCreate()
sc = spark.sparkContext

hosts = (
    sc.parallelize(range(PARTITIONS), PARTITIONS)
    .map(lambda _: socket.gethostname())
    .distinct()
    .collect()
)

total = (
    spark.range(0, N, numPartitions=PARTITIONS)
    .selectExpr("sum(id % 7) as s")
    .collect()[0]["s"]
)

q, r = divmod(N, 7)
expected = q * 21 + r * (r - 1) // 2

print("spark version:", spark.version)
print("default parallelism:", sc.defaultParallelism)
print("executor hosts:", sorted(hosts))
print("sum:", total, "expected:", expected, "OK" if total == expected else "MISMATCH")

spark.stop()
