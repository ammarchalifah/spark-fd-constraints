import argparse
import csv
import glob
import hashlib
import json
import os
import re
import subprocess
import threading
import time
from pyspark.sql import SparkSession

SCENARIOS = [
    ("spj_off_aqe_off_fd_off", "false", "false", "false"),
    ("spj_off_aqe_on_fd_off", "true", "false", "false"),
    ("spj_off_aqe_off_fd_on", "false", "true", "false"),
    ("spj_off_aqe_on_fd_on", "true", "true", "false"),
    ("spj_on_aqe_off_fd_off", "false", "false", "true"),
    ("spj_on_aqe_on_fd_off", "true", "false", "true"),
    ("spj_on_aqe_off_fd_on", "false", "true", "true"),
    ("spj_on_aqe_on_fd_on", "true", "true", "true"),
]

SPJ_CONFS = [
    "spark.sql.sources.v2.bucketing.enabled",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled",
    "spark.sql.sources.v2.bucketing.shuffle.enabled",
    "spark.sql.iceberg.planning.preserve-data-grouping",
]

BUCKET_KEYS = {
    "store_sales": "ss_customer_sk",
    "catalog_sales": "cs_bill_customer_sk",
    "web_sales": "ws_bill_customer_sk",
    "store_returns": "sr_customer_sk",
    "catalog_returns": "cr_returning_customer_sk",
    "web_returns": "wr_returning_customer_sk",
    "customer": "c_customer_sk",
}

TABLES = [
    *BUCKET_KEYS,
    "call_center", "catalog_page", "customer_address", "customer_demographics", "date_dim",
    "household_demographics", "income_band", "inventory", "item", "promotion", "reason", "ship_mode",
    "store", "time_dim", "warehouse", "web_page", "web_site",
]


def convert_tables(spark, source: str, buckets: int):
    spark.catalog.setCurrentCatalog("spark_catalog")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    shuffle_partitions = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", str(buckets * 2))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS ice.default")
    for table in TABLES:
        src = f"parquet.`{source}/{table}`"
        t0 = time.monotonic()
        if not spark.catalog.tableExists(f"ice.default.{table}"):
            key = BUCKET_KEYS.get(table)
            part = f"PARTITIONED BY (bucket({buckets}, {key}))" if key else ""
            spark.sql(
                f"CREATE TABLE ice.default.{table} USING iceberg {part} TBLPROPERTIES ("
                "'write.parquet.compression-codec'='snappy', 'write.distribution-mode'='hash', 'read.split.target-size'='268435456', "
                f"'write.spark.advisory-partition-size-bytes'='1073741824') AS SELECT * FROM {src}"
            )
        want = spark.sql(f"SELECT count(*) FROM {src}").collect()[0][0]
        got = spark.sql(f"SELECT count(*) FROM ice.default.{table}").collect()[0][0]
        files, size, parts = spark.sql(
            f"SELECT count(*), sum(file_size_in_bytes), count(DISTINCT partition) FROM ice.default.{table}.files"
            if table in BUCKET_KEYS
            else f"SELECT count(*), sum(file_size_in_bytes), 1 FROM ice.default.{table}.files"
        ).collect()[0]
        print(
            f"[TABLE] {table}: rows={got} files={files} gb={(size or 0) / 1e9:.1f} partitions={parts} "
            f"sec={time.monotonic() - t0:.0f}",
            flush=True,
        )
        if want != got:
            raise RuntimeError(f"row count mismatch for {table}: parquet {want}, iceberg {got}")
    spark.conf.set("spark.sql.shuffle.partitions", shuffle_partitions)


def natural_sort_key(path: str):
    name = os.path.splitext(os.path.basename(path))[0]
    m = re.match(r"q(\d+)([a-z]*)", name)
    if m:
        return (int(m.group(1)), m.group(2))
    return (9999, name)


def count_shuffles(jplan) -> int:
    count = 0
    stack = [jplan]
    while stack:
        node = stack.pop()
        cls = node.getClass().getSimpleName()
        if cls == "AdaptiveSparkPlanExec":
            stack.append(node.executedPlan())
            continue
        if cls.endswith("QueryStageExec"):
            stack.append(node.plan())
            continue
        if cls == "ShuffleExchangeExec":
            count += 1
        for seq in (node.children(), node.subqueries()):
            it = seq.iterator()
            while it.hasNext():
                stack.append(it.next())
    return count


def executor_count(spark) -> int:
    return spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos().__len__() - 1


def executor_set(spark) -> set:
    infos = spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()
    return {(i.host(), i.port()) for i in infos}


def wait_for_executors(spark, count: int, timeout_sec: int):
    deadline = time.monotonic() + timeout_sec
    while executor_count(spark) < count and time.monotonic() < deadline:
        time.sleep(10)


def load_ok(path: str):
    if not os.path.exists(path):
        return None
    with open(path) as f:
        rec = json.load(f)
    return None if rec["error"] else rec


def sync_to_s3(local_dir: str, s3_prefix: str):
    subprocess.run(
        ["aws", "s3", "sync", local_dir, s3_prefix, "--only-show-errors"],
        check=False,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--queries-dir", required=True)
    parser.add_argument("--results-dir", required=True)
    parser.add_argument("--s3-results", required=True)
    parser.add_argument("--only-queries", default="")
    parser.add_argument("--min-executors", type=int, default=0)
    parser.add_argument("--timeout-sec", type=int, default=7200)
    parser.add_argument("--parquet-source", required=True)
    parser.add_argument("--buckets", type=int, default=2048)
    args = parser.parse_args()

    os.makedirs(args.results_dir, exist_ok=True)
    raw_dir = os.path.join(args.results_dir, "raw")
    os.makedirs(raw_dir, exist_ok=True)
    if args.s3_results.startswith("s3://"):
        subprocess.run(
            ["aws", "s3", "sync", args.s3_results.rstrip("/") + "/raw/", raw_dir, "--only-show-errors"], check=True
        )

    spark = SparkSession.builder.appName("fd-shuffle-benchmark").getOrCreate()

    query_files = sorted(glob.glob(os.path.join(args.queries_dir, "*.sql")), key=natural_sort_key)
    if args.only_queries:
        allowed = {q.strip() for q in args.only_queries.split(",") if q.strip()}
        query_files = [p for p in query_files if os.path.splitext(os.path.basename(p))[0] in allowed]

    print(f"Loaded {len(query_files)} TPC-DS queries", flush=True)

    wait_for_executors(spark, args.min_executors, 1800)
    print(f"Executors: {executor_count(spark)}", flush=True)
    convert_tables(spark, args.parquet_source.rstrip("/"), args.buckets)
    spark.sql("USE icefd.default")
    spark.sql("SELECT d_year, count(*) FROM date_dim GROUP BY d_year").collect()
    spark.sql("SELECT ss_store_sk, count(*) FROM store_sales GROUP BY ss_store_sk").collect()

    for qidx, qpath in enumerate(query_files):
        qname = os.path.splitext(os.path.basename(qpath))[0]
        with open(qpath) as f:
            sql_text = f.read().strip()

        shift = qidx % len(SCENARIOS)
        for scen_name, aqe_val, fd_val, spj_val in SCENARIOS[shift:] + SCENARIOS[:shift]:
            out_json = os.path.join(raw_dir, f"{qname}__{scen_name}.json")
            if load_ok(out_json):
                print(f"[SKIP] {qname} {scen_name} (already exists)", flush=True)
                continue

            spark.conf.set("spark.sql.adaptive.enabled", aqe_val)
            spark.conf.set("spark.sql.optimizer.functionalDependency.enabled", fd_val)
            for conf in SPJ_CONFS:
                spark.conf.set(conf, spj_val)
            spark.conf.set("spark.sql.requireAllClusterKeysForCoPartition", "false" if spj_val == "true" else "true")
            spark.catalog.clearCache()

            for attempt in range(3):
                wait_for_executors(spark, args.min_executors, 900)
                executors_before = executor_set(spark)
                spark.sparkContext._jvm.System.gc()
                executors_start = executor_count(spark)
                timer = threading.Timer(args.timeout_sec, spark.sparkContext.cancelAllJobs)
                timer.start()
                t0 = time.monotonic()
                error_msg = ""
                shuffle_cnt = -1
                plan_str = ""
                row_count = -1
                rows_hash = ""
                try:
                    df = spark.sql(sql_text)
                    rows = df.collect()
                    elapsed = round(time.monotonic() - t0, 3)
                    row_count = len(rows)
                    rows_hash = hashlib.md5("\n".join(sorted(map(str, rows))).encode()).hexdigest()
                    jexec = df._jdf.queryExecution().executedPlan()
                    shuffle_cnt = count_shuffles(jexec)
                    plan_str = jexec.toString()
                    print(
                        f"[OK] {qname} {scen_name}: time={elapsed}s shuffles={shuffle_cnt} rows={len(rows)}",
                        flush=True,
                    )
                except Exception as e:
                    elapsed = round(time.monotonic() - t0, 3)
                    error_msg = str(e)
                    plan_str = f"ERROR: {error_msg}"
                    print(f"[ERR] {qname} {scen_name}: time={elapsed}s err={error_msg[:200]}", flush=True)

                timer.cancel()

                rec = {
                    "query": qname,
                    "scenario": scen_name,
                    "time_sec": elapsed,
                    "shuffle_count": shuffle_cnt,
                    "physical_plan": plan_str,
                    "error": error_msg,
                    "row_count": row_count,
                    "rows_hash": rows_hash,
                    "executors_start": executors_start,
                    "executors_end": executor_count(spark),
                    "attempt": attempt,
                }
                if executor_set(spark) == executors_before and not error_msg:
                    break
                print(f"[RETRY] {qname} {scen_name}: executors changed or query failed", flush=True)

            with open(out_json, "w") as f:
                json.dump(rec, f)

            sync_to_s3(raw_dir, args.s3_results.rstrip("/") + "/raw/")

    # Assemble final CSV
    csv_path = os.path.join(args.results_dir, "iceberg_benchmark.csv")
    fieldnames = ["query"]
    for scen_name, *_ in SCENARIOS:
        fieldnames.extend([
            f"{scen_name}_time_sec",
            f"{scen_name}_shuffle_count",
            f"{scen_name}_row_count",
            f"{scen_name}_rows_hash",
            f"{scen_name}_physical_plan",
            f"{scen_name}_error",
        ])

    with open(csv_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for qpath in query_files:
            qname = os.path.splitext(os.path.basename(qpath))[0]
            row = {"query": qname}
            for scen_name, *_ in SCENARIOS:
                out_json = os.path.join(raw_dir, f"{qname}__{scen_name}.json")
                rec = load_ok(out_json)
                if rec is None:
                    with open(out_json) as jf:
                        row[f"{scen_name}_error"] = json.load(jf)["error"]
                else:
                    row[f"{scen_name}_time_sec"] = rec["time_sec"]
                    row[f"{scen_name}_shuffle_count"] = rec["shuffle_count"]
                    row[f"{scen_name}_row_count"] = rec["row_count"]
                    row[f"{scen_name}_rows_hash"] = rec["rows_hash"]
                    row[f"{scen_name}_physical_plan"] = rec["physical_plan"]
            w.writerow(row)

    subprocess.run(
        ["aws", "s3", "cp", csv_path, args.s3_results.rstrip("/") + "/iceberg_benchmark.csv"],
        check=True,
    )
    done_path = os.path.join(args.results_dir, "DONE")
    with open(done_path, "w") as f:
        f.write("OK\n")
    subprocess.run(
        ["aws", "s3", "cp", done_path, args.s3_results.rstrip("/") + "/DONE"],
        check=True,
    )
    print("ALL DONE! Final CSV uploaded.", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
