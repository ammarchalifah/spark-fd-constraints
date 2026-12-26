#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

AWS_PROFILE=""
AWS_REGION="eu-central-1"
S3_BUCKET=""
S3_PREFIX="spark-fd-bench"
WORK_DIR="${WORK_DIR:-/tmp/spark-fd-build}"
SKIP_UPLOAD="false"

usage() {
  cat <<EOF
Usage: $(basename "$0") --profile <aws-profile> --s3-bucket <bucket> [options]

Builds Spark from PR #61680 ($SPARK_COMMIT), Iceberg Spark runtime ($ICEBERG_COMMIT),
and the benchmark FD catalogs, then uploads the bundle to S3.

Required:
  --profile <name>        AWS CLI profile (no default)
  --s3-bucket <bucket>    Target S3 bucket for artifacts

Options:
  --region <region>       AWS region (default: $AWS_REGION)
  --s3-prefix <prefix>    S3 key prefix (default: $S3_PREFIX)
  --work-dir <dir>        Local build directory (default: $WORK_DIR)
  --spark-commit <sha>    Spark commit to build (default: $SPARK_COMMIT)
  --iceberg-commit <sha>  Iceberg commit to build (default: $ICEBERG_COMMIT)
  --skip-upload           Build locally without uploading to S3
  -h, --help              Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) AWS_PROFILE="$2"; shift 2 ;;
    --region) AWS_REGION="$2"; shift 2 ;;
    --s3-bucket) S3_BUCKET="$2"; shift 2 ;;
    --s3-prefix) S3_PREFIX="$2"; shift 2 ;;
    --work-dir) WORK_DIR="$2"; shift 2 ;;
    --spark-commit) SPARK_COMMIT="$2"; shift 2 ;;
    --iceberg-commit) ICEBERG_COMMIT="$2"; shift 2 ;;
    --skip-upload) SKIP_UPLOAD="true"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1" ;;
  esac
done

if [[ "$SKIP_UPLOAD" != "true" ]]; then
  require_aws_profile "$AWS_PROFILE"
  require_arg "s3-bucket" "$S3_BUCKET"
fi
require_cmd git
require_cmd java
require_cmd javac
require_cmd jar

JAVA_MAJOR="$(java -version 2>&1 | awk -F'[".]' '/version/ {print ($2 == "1" ? $3 : $2); exit}')"
if [[ -z "$JAVA_MAJOR" || "$JAVA_MAJOR" -lt 21 ]]; then
  die "Java 21+ is required to build Spark (detected: ${JAVA_MAJOR:-unknown}). Set JAVA_HOME to a JDK 21 installation."
fi

# Keeps macOS tar from adding ._* files to the bundle.
export COPYFILE_DISABLE=1

# Resolve symlinks in WORK_DIR (e.g. macOS /tmp -> /private/tmp) so BSD cpio in make-distribution.sh succeeds.
mkdir -p "$WORK_DIR/out"
WORK_DIR="$(cd "$WORK_DIR" && pwd -P)"

echo "=== [1/4] Cloning & building Spark @ $SPARK_COMMIT ==="
if [[ ! -d "$WORK_DIR/spark/.git" ]]; then
  git clone --no-checkout "$SPARK_REPO" "$WORK_DIR/spark"
fi
git -C "$WORK_DIR/spark" fetch origin "$SPARK_COMMIT"
git -C "$WORK_DIR/spark" checkout --force "$SPARK_COMMIT"
(
  cd "$WORK_DIR/spark"
  ./dev/make-distribution.sh --name "fd-${SPARK_COMMIT:0:10}" --tgz -Phadoop-cloud -DskipTests
)
SPARK_TGZ="$(ls -1 "$WORK_DIR"/spark/spark-*-bin-fd-*.tgz | head -n1)"
cp "$SPARK_TGZ" "$WORK_DIR/out/spark-fd.tgz"

echo "=== [2/4] Extracting 103 TPC-DS queries from Spark test resources ==="
tar -czf "$WORK_DIR/out/tpcds-queries.tgz" -C "$WORK_DIR/spark/sql/core/src/test/resources/tpcds" .

echo "=== [3/4] Cloning & building Iceberg Spark runtime @ $ICEBERG_COMMIT ==="
if [[ ! -d "$WORK_DIR/iceberg/.git" ]]; then
  git clone --no-checkout "$ICEBERG_REPO" "$WORK_DIR/iceberg"
fi
git -C "$WORK_DIR/iceberg" fetch origin "$ICEBERG_COMMIT"
git -C "$WORK_DIR/iceberg" checkout --force "$ICEBERG_COMMIT"
(
  cd "$WORK_DIR/iceberg"
  ./gradlew -DsparkVersions=4.2 -DscalaVersion=2.13 :iceberg-spark:iceberg-spark-runtime-4.2_2.13:shadowJar -x test
)
ICEBERG_JAR="$(find "$WORK_DIR/iceberg/spark/v4.2/spark-runtime/build/libs" -name 'iceberg-spark-runtime-4.2_2.13-*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' ! -name '*-tests.jar' | head -n1)"
cp "$ICEBERG_JAR" "$WORK_DIR/out/iceberg-spark-runtime.jar"

echo "=== [4/4] Compiling FdParquetCatalog and FdIcebergCatalog ==="
SPARK_DIST_DIR="$WORK_DIR/spark/dist"
SPARK_CP="$SPARK_DIST_DIR/jars/*:$WORK_DIR/out/iceberg-spark-runtime.jar"
mkdir -p "$WORK_DIR/classes-parquet" "$WORK_DIR/classes-iceberg"

javac -cp "$SPARK_CP" -d "$WORK_DIR/classes-parquet" "$REPO_ROOT/catalogs/FdParquetCatalog.java"
jar cf "$WORK_DIR/out/fd-parquet-catalog.jar" -C "$WORK_DIR/classes-parquet" .

javac -cp "$SPARK_CP" -d "$WORK_DIR/classes-iceberg" "$REPO_ROOT/catalogs/FdIcebergCatalog.java"
jar cf "$WORK_DIR/out/fd-iceberg-catalog.jar" -C "$WORK_DIR/classes-iceberg" .

if [[ "$SKIP_UPLOAD" == "true" ]]; then
  echo "Build complete (upload skipped). Artifacts in: $WORK_DIR/out"
  exit 0
fi

ARTIFACTS_URI="s3://${S3_BUCKET}/${S3_PREFIX}/artifacts"
echo "=== Uploading artifacts to $ARTIFACTS_URI ==="
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$WORK_DIR/out/spark-fd.tgz" "$ARTIFACTS_URI/spark-fd.tgz"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$WORK_DIR/out/tpcds-queries.tgz" "$ARTIFACTS_URI/tpcds-queries.tgz"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$WORK_DIR/out/iceberg-spark-runtime.jar" "$ARTIFACTS_URI/iceberg-spark-runtime.jar"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$WORK_DIR/out/fd-parquet-catalog.jar" "$ARTIFACTS_URI/fd-parquet-catalog.jar"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$WORK_DIR/out/fd-iceberg-catalog.jar" "$ARTIFACTS_URI/fd-iceberg-catalog.jar"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 sync "$REPO_ROOT/spark-jobs" "$ARTIFACTS_URI/spark-jobs"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 sync "$REPO_ROOT/queries/custom" "$ARTIFACTS_URI/queries-custom"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/fds/valid_fds.csv" "$ARTIFACTS_URI/valid_fds.csv"
aws_cmd "$AWS_PROFILE" "$AWS_REGION" s3 cp "$REPO_ROOT/patches/dsdgen-order-nulls.patch" "$ARTIFACTS_URI/dsdgen-order-nulls.patch"

echo "Done. All artifacts uploaded to $ARTIFACTS_URI"
