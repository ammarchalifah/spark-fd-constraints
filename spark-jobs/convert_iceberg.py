import argparse

from pyspark.sql import SparkSession
from run_iceberg import convert_tables, wait_for_executors

p = argparse.ArgumentParser()
p.add_argument("--source", required=True)
p.add_argument("--buckets", type=int, default=256)
p.add_argument("--min-executors", type=int, default=0)
a = p.parse_args()
spark = SparkSession.builder.appName("tpcds-order-nulls-iceberg").getOrCreate()
wait_for_executors(spark, a.min_executors, 1800)
convert_tables(spark, a.source.rstrip("/"), a.buckets)
spark.stop()
