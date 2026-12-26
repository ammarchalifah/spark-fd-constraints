"""Check SF1000 row counts and drop any declared FD that the generated data violates."""
import argparse
import csv
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr

SF1000_ROWS = {
    "store_sales": 2879987999, "catalog_sales": 1439980416, "web_sales": 720000376,
    "store_returns": 287999764, "catalog_returns": 143996756, "web_returns": 71997522,
    "inventory": 783000000, "customer": 12000000, "customer_address": 6000000,
    "customer_demographics": 1920800, "item": 300000, "date_dim": 73049, "store": 1002,
}

p = argparse.ArgumentParser()
p.add_argument("--data", required=True)
p.add_argument("--fds-in", required=True)
p.add_argument("--fds-out", required=True)
p.add_argument("--check-sf1000-rows", action="store_true")
a = p.parse_args()
spark = SparkSession.builder.appName("tpcds-sf1000-validate").getOrCreate()

if a.check_sf1000_rows:
    bad = []
    for t, want in SF1000_ROWS.items():
        got = spark.read.parquet(f"{a.data}/{t}").count()
        print(f"[ROWS] {t}: got={got} want={want}", flush=True)
        if got != want:
            bad.append(t)
    if bad:
        raise SystemExit(f"row count mismatch: {bad}")

with open(a.fds_in) as f:
    reader = csv.DictReader(f)
    fields, rows = reader.fieldnames, list(reader)
groups = defaultdict(list)
for r in rows:
    groups[r["table_name"], r["fd_source"]].append(r["fd_target"])
violated = set()
for (t, src), targets in groups.items():
    df = spark.read.parquet(f"{a.data}/{t}")
    inner = [
        f"(count(distinct {c}) > 1 OR (count({c}) > 0 AND count({c}) < count(*))) AS v{i}" for i, c in enumerate(targets)
    ]
    res = df.groupBy(src).agg(*[expr(x) for x in inner])
    out = res.selectExpr(*[f"count_if(v{i}) AS n{i}" for i in range(len(targets))]).collect()[0]
    for i, c in enumerate(targets):
        if out[i]:
            violated.add((t, src, c))
            print(f"[FD_VIOLATED] {t}: {src} -> {c} groups={out[i]}", flush=True)
keep = [r for r in rows if (r["table_name"], r["fd_source"], r["fd_target"]) not in violated]
with open(a.fds_out, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=fields)
    w.writeheader()
    w.writerows(keep)
print(f"[FDS] declared={len(rows)} violated={len(violated)} kept={len(keep)}", flush=True)
spark.stop()
