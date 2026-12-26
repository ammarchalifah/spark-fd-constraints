# Spark Functional Dependency Constraints — Reproducible Benchmark & Paper

Reproducible benchmark suite and technical paper for functional-dependency (FD) shuffle elimination in Apache Spark SQL:

- **Spark PR:** [apache/spark#61680](https://github.com/apache/spark/pull/61680)
- **SPIP:** [SPARK-62827](https://issues.apache.org/jira/browse/SPARK-62827)
- **Pinned Spark commit:** [`32b2060431`](https://github.com/ammarchalifah/spark/commit/32b20604314558ecb8a4d335e7c4fdd4656738d6)
- **Paper:** [`paper/paper.pdf`](paper/paper.pdf) (LaTeX source in [`paper/paper.tex`](paper/paper.tex))

This repository does **not** vendor Apache Spark or TPC-DS source code. Scripts pull the exact pinned commits at build/runtime.

## Repository layout

- `scripts/build-spark.sh` — clones `ammarchalifah/spark` at `32b2060431`, extracts the 103 TPC-DS queries from Spark's test resources, builds Apache Iceberg Spark runtime (`5a1f5a508e`), compiles the two thin FD catalogs (`catalogs/`), and uploads the bundle to S3.
- `scripts/generate-data-emr.sh` — launches a transient AWS EMR cluster that clones `databricks/tpcds-kit` (`1b7fb75`), optionally applies `patches/dsdgen-order-nulls.patch` for the order-consistent dataset, generates Parquet at `--scale-factor`, and writes to S3.
- `scripts/convert-iceberg-emr.sh` — launches a transient AWS EMR cluster to convert the Parquet dataset into Apache Iceberg tables partitioned by `bucket(<buckets>, <customer_key>)`.
- `scripts/run-benchmark-ec2.sh` — launches a standalone Spark EC2 cluster (1 driver + N workers) running the custom Spark PR build, executes TPC-DS and/or the 6 custom reporting queries (`queries/custom/`), stores CSVs, physical plans, and checksums in S3 + `--output-dir`, and terminates the cluster on exit.
- `scripts/teardown-ec2.sh` — terminates any leftover EC2 instances for a given `--run-id`.
- `paper/` — LaTeX source (`paper.tex`, figures, tables, SQL listings) and compiled `paper.pdf`.

## Prerequisites

- AWS CLI v2 configured with a named profile. **Every script requires `--profile <name>` with no default.**
- An S3 bucket you own, a VPC subnet, an EC2 security group allowing intra-group traffic, an EC2 IAM instance profile with S3 read/write on your bucket, and standard EMR roles (`EMR_DefaultRole`, `EMR_EC2_DefaultRole`).
- For `build-spark.sh`: Java 21 (`javac`, `jar`), `git`, and enough disk/RAM to build Spark and Iceberg.

See `config.env.example` for all configurable parameters.

## Quickstart (small-scale SF1 example)

```bash
# 1. Build custom Spark PR + Iceberg runtime + FD catalogs and upload to S3
./scripts/build-spark.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket

# 2. Generate TPC-DS SF1 Parquet data on EMR (standard or order-nulls)
./scripts/generate-data-emr.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket \
  --subnet-id subnet-xxxxxxxx \
  --scale-factor 1 \
  --dataset order-nulls \
  --core-count 2 \
  --wait

# 3. Convert Parquet to Iceberg (bucketed by customer key) on EMR
./scripts/convert-iceberg-emr.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket \
  --subnet-id subnet-xxxxxxxx \
  --scale-factor 1 \
  --dataset order-nulls \
  --buckets 256 \
  --core-count 2 \
  --wait

# 4. Run benchmarks on an EC2 standalone Spark cluster with the custom Spark build
./scripts/run-benchmark-ec2.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket \
  --subnet-id subnet-xxxxxxxx \
  --security-group-id sg-xxxxxxxx \
  --iam-instance-profile my-ec2-s3-profile \
  --scale-factor 1 \
  --dataset order-nulls \
  --format both \
  --suites both \
  --driver-type r6i.xlarge \
  --worker-type r6id.2xlarge \
  --worker-count 2 \
  --driver-mem 16g \
  --exec-mem 16g \
  --exec-cores 4 \
  --output-dir ./results
```

## TPC-DS EULA notice

This repository does **not** redistribute `tpcds-kit` or any TPC source files. `scripts/generate-data-emr.sh` clones the public `databricks/tpcds-kit` repository at runtime; use of `tpcds-kit` is governed by the TPC End User License Agreement (EULA). Under Clause 4.b of the TPC EULA, modifying the generator for research is permitted, and `patches/dsdgen-order-nulls.patch` is a standalone unified diff for the order-consistent NULL experiment. Datasets generated with `--dataset order-nulls` are **non-standard derived datasets**, and results produced by these scripts are **not** official TPC Benchmark Results.

## Paper

The compiled paper is at [`paper/paper.pdf`](paper/paper.pdf). To rebuild from source:

```bash
cd paper
tectonic paper.tex   # or pdflatex paper.tex (run twice)
```
