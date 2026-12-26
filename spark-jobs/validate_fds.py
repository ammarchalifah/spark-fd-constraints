"""Keep only the declared functional dependencies that hold in the generated data."""
import argparse
import csv
import io
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr

p = argparse.ArgumentParser()
p.add_argument("--data", required=True)
p.add_argument("--fds-in", required=True)
p.add_argument("--fds-out", required=True, help="output CSV file (any Hadoop path)")
a = p.parse_args()
spark = SparkSession.builder.appName("validate-fds").getOrCreate()

text = "\n".join(r[0] for r in spark.read.text(a.fds_in, wholetext=True).collect())
reader = csv.DictReader(io.StringIO(text))
fields, rows = reader.fieldnames, list(reader)
groups = defaultdict(list)
for r in rows:
    groups[r["table_name"], r["fd_source"]].append(r["fd_target"])
violated = set()
for (t, src), targets in groups.items():
    df = spark.read.parquet(f"{a.data}/{t}")
    checks = [
        expr(f"(count(distinct {c}) > 1 OR (count({c}) > 0 AND count({c}) < count(*))) AS v{i}")
        for i, c in enumerate(targets)
    ]
    out = (
        df.groupBy(*[c.strip() for c in src.split("+")])
        .agg(*checks)
        .selectExpr(*[f"count_if(v{i}) AS n{i}" for i in range(len(targets))])
        .collect()[0]
    )
    for i, c in enumerate(targets):
        if out[i]:
            violated.add((t, src, c))
            print(f"[FD_VIOLATED] {t}: {src} -> {c} groups={out[i]}", flush=True)

buf = io.StringIO()
w = csv.DictWriter(buf, fieldnames=fields, lineterminator="\n")
w.writeheader()
w.writerows(r for r in rows if (r["table_name"], r["fd_source"], r["fd_target"]) not in violated)
path = spark._jvm.org.apache.hadoop.fs.Path(a.fds_out)
stream = path.getFileSystem(spark._jsc.hadoopConfiguration()).create(path, True)
stream.write(bytearray(buf.getvalue().encode()))
stream.close()
print(f"[FDS] declared={len(rows)} violated={len(violated)} kept={len(rows) - len(violated)}", flush=True)
spark.stop()
