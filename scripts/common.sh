#!/usr/bin/env bash
set -euo pipefail

# Pinned upstream references (no Spark source code is vendored in this repo).
# Spark PR: https://github.com/apache/spark/pull/61680 (SPIP: SPARK-62827)
SPARK_REPO="${SPARK_REPO:-https://github.com/ammarchalifah/spark.git}"
SPARK_COMMIT="${SPARK_COMMIT:-32b20604314558ecb8a4d335e7c4fdd4656738d6}"

ICEBERG_REPO="${ICEBERG_REPO:-https://github.com/apache/iceberg.git}"
ICEBERG_COMMIT="${ICEBERG_COMMIT:-5a1f5a508e55e42a183e03652129b3365f339adc}"

TPCDS_KIT_REPO="${TPCDS_KIT_REPO:-https://github.com/databricks/tpcds-kit.git}"
TPCDS_KIT_COMMIT="${TPCDS_KIT_COMMIT:-1b7fb75}"

die() {
  echo "ERROR: $*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "Required command not found: $1"
}

require_arg() {
  local name="$1"
  local val="${2:-}"
  [[ -n "$val" ]] || die "Missing required argument: --${name}"
}

require_aws_profile() {
  local profile="${1:-}"
  [[ -n "$profile" ]] || die "Missing required --profile <aws-profile>. No default AWS profile is allowed."
  require_cmd aws
}

aws_cmd() {
  local profile="$1"
  local region="$2"
  shift 2
  aws --profile "$profile" --region "$region" "$@"
}

dataset_slug() {
  local sf="$1"
  local dataset="$2"
  case "$dataset" in
    standard) echo "sf${sf}" ;;
    order-nulls) echo "sf${sf}-order-nulls" ;;
    *) die "Invalid --dataset '$dataset' (expected 'standard' or 'order-nulls')" ;;
  esac
}
